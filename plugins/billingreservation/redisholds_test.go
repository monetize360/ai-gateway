package billingreservation

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/redis/go-redis/v9"
)

const (
	testTenant  = "tenant-1"
	testAccount = "account-1"
	testWallet  = "wallet-1"
)

type balanceRecorder struct {
	mu       sync.Mutex
	messages []balanceUpdateMessage
}

func (r *balanceRecorder) PublishBalance(_ context.Context, _, _ string, payload []byte) error {
	var message balanceUpdateMessage
	if err := json.Unmarshal(payload, &message); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, message)
	return nil
}

type fundingFunc func(orgID, provider, model string) (string, string, bool, error)

func (f fundingFunc) ResolvePrepaidFunding(_ context.Context, orgID, provider, model string) (string, string, bool, error) {
	return f(orgID, provider, model)
}

// startRedis runs a private redis-server for the test. The scripts must run on a real server.
func startRedis(t *testing.T) string {
	t.Helper()
	binary, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	_, port, _ := net.SplitHostPort(address)
	command := exec.Command(binary, "--port", port, "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", t.TempDir())
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = command.Process.Kill(); _ = command.Wait() })
	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	for attempt := 0; attempt < 100; attempt++ {
		if client.Ping(context.Background()).Err() == nil {
			return address
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("redis-server did not start")
	return ""
}

func newRedisPlugin(t *testing.T, config Config) (*Plugin, *balanceRecorder) {
	t.Helper()
	config.BaseURL = "http://127.0.0.1:1"
	config.TimeoutMS = 1000
	config.BalanceRedis = &BalanceRedisConfig{Address: schemas.NewEnvVar(startRedis(t))}
	plugin, err := Init(&config, nil, bifrost.NewNoOpLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.Cleanup() })
	recorder := &balanceRecorder{}
	plugin.SetBalanceEventPublisher(recorder)
	return plugin, recorder
}

// seedWallet writes a wallet with a balance of 10 into the bucket of its account, like MPilot's seeder.
func seedWallet(t *testing.T, store *redisHoldStore) (bucket int, prefix string) {
	t.Helper()
	bucket = accountBucket(testAccount, store.bucketCount)
	prefix = store.bucketPrefix(testTenant, bucket)
	ctx := context.Background()
	must(t, store.client.Set(ctx, prefix+"seeded", store.bucketCount, 0).Err())
	must(t, store.client.HSet(ctx, prefix+"w:"+testWallet,
		"bal", 10_000_000, "res", 0, "avail", 10_000_000, "acct", testAccount, "elig", 1, "svc", "").Err())
	must(t, store.client.HSet(ctx, store.bucketPrefix(testTenant, -1)+"wb", testWallet, bucket).Err())
	return bucket, prefix
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func reserved(t *testing.T, store *redisHoldStore, walletKey string) string {
	t.Helper()
	value, err := store.client.HGet(context.Background(), walletKey, "res").Result()
	must(t, err)
	return value
}

func holdPayload(requestID string, allowOverage bool) reserveRequest {
	return reserveRequest{AccountID: testAccount, WalletID: testWallet, RequestID: requestID, Amount: "4",
		TTLSeconds: 60, AllowOverage: allowOverage}
}

func TestRedisHoldCarriesOverageAndReleases(t *testing.T) {
	t.Parallel()
	plugin, recorder := newRedisPlugin(t, Config{})
	_, prefix := seedWallet(t, plugin.redisHolds)
	ctx := context.Background()
	for _, allowOverage := range []bool{true, false} {
		requestID := "request-" + strconv.FormatBool(allowOverage)
		holdID, _, err := plugin.reserve(ctx, testTenant, holdPayload(requestID, allowOverage))
		must(t, err)
		over, err := plugin.redisHolds.client.HGet(ctx, prefix+"h:"+testWallet+":"+requestID, "over").Result()
		must(t, err)
		created := recorder.messages[len(recorder.messages)-1].HoldChanges[0]
		if (over == "1") != allowOverage || created.AllowOverage != allowOverage {
			t.Fatalf("overage in Redis = %s, published = %v, want %v", over, created.AllowOverage, allowOverage)
		}
		if got := reserved(t, plugin.redisHolds, prefix+"w:"+testWallet); got != "4000000" {
			t.Fatalf("reserved = %s", got)
		}
		_, err = plugin.release(ctx, testTenant, holdID, requestID)
		must(t, err)
		if got := reserved(t, plugin.redisHolds, prefix+"w:"+testWallet); got != "0" {
			t.Fatalf("reserved after release = %s", got)
		}
	}
	_, status, err := plugin.reserve(ctx, testTenant, reserveRequest{AccountID: testAccount, WalletID: testWallet,
		RequestID: "too-much", Amount: "10.01", TTLSeconds: 60})
	if err == nil || status != http.StatusConflict {
		t.Fatalf("reserve above the balance = %d, %v", status, err)
	}
}

// moveWallet starts a bucket move the way MPilot's BalanceMetadataSynchronizer does and returns the
// function that finishes it, together with the prefix the wallet moves to.
func moveWallet(t *testing.T, store *redisHoldStore, bucket int, prefix, holdID, requestID string) (string, func()) {
	t.Helper()
	ctx := context.Background()
	target := (bucket + 1) % store.bucketCount
	targetPrefix := store.bucketPrefix(testTenant, target)
	directory := store.bucketPrefix(testTenant, -1)
	must(t, store.client.Set(ctx, targetPrefix+"seeded", store.bucketCount, 0).Err())
	must(t, store.client.Rename(ctx, prefix+"w:"+testWallet, prefix+"wm:"+testWallet).Err())
	return targetPrefix, func() {
		fields := store.client.HGetAll(ctx, prefix+"wm:"+testWallet).Val()
		store.client.HSet(ctx, targetPrefix+"w:"+testWallet, fields)
		member := testWallet + ":" + requestID
		if hold := store.client.HGetAll(ctx, prefix+"h:"+member).Val(); len(hold) > 0 {
			store.client.HSet(ctx, targetPrefix+"h:"+member, hold)
			store.client.Set(ctx, targetPrefix+"hid:"+holdID, member, time.Minute)
			store.client.HSet(ctx, directory+"hb", holdID, target)
			store.client.Del(ctx, prefix+"h:"+member, prefix+"hid:"+holdID)
		}
		store.client.HSet(ctx, directory+"wb", testWallet, target)
		store.client.Del(ctx, prefix+"wm:"+testWallet)
	}
}

func TestRedisReleaseAndGiveUpFollowAMovingWallet(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"release", "give up"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			plugin, _ := newRedisPlugin(t, Config{})
			store := plugin.redisHolds
			bucket, prefix := seedWallet(t, store)
			ctx := context.Background()
			holdID, _, err := plugin.reserve(ctx, testTenant, holdPayload("request-1", true))
			must(t, err)
			targetPrefix, finishMove := moveWallet(t, store, bucket, prefix, holdID, "request-1")
			time.AfterFunc(100*time.Millisecond, finishMove)
			if operation == "release" {
				_, err = plugin.release(ctx, testTenant, holdID, "request-1")
			} else {
				err = store.giveUp(ctx, testTenant, testAccount, &holdUse{hold: &walletOpHold{ID: holdID}})
			}
			must(t, err)
			if got := reserved(t, store, targetPrefix+"w:"+testWallet); got != "0" {
				t.Fatalf("reserved in the new bucket = %s, want 0", got)
			}
			if store.client.Exists(ctx, prefix+"w:"+testWallet).Val() != 0 {
				t.Fatal("the release recreated the wallet in the bucket it left")
			}
		})
	}
}

func TestRedisReserveWaitsForAnArrivingWallet(t *testing.T) {
	t.Parallel()
	plugin, _ := newRedisPlugin(t, Config{})
	store := plugin.redisHolds
	bucket, prefix := seedWallet(t, store)
	ctx := context.Background()
	// The wallet is still in another bucket and moving to the bucket of its account.
	source := (bucket + 1) % store.bucketCount
	sourcePrefix := store.bucketPrefix(testTenant, source)
	directory := store.bucketPrefix(testTenant, -1) + "wb"
	fields := store.client.HGetAll(ctx, prefix+"w:"+testWallet).Val()
	must(t, store.client.HSet(ctx, sourcePrefix+"wm:"+testWallet, fields).Err())
	must(t, store.client.Del(ctx, prefix+"w:"+testWallet).Err())
	must(t, store.client.HSet(ctx, directory, testWallet, source).Err())
	time.AfterFunc(100*time.Millisecond, func() {
		store.client.HSet(ctx, prefix+"w:"+testWallet, fields)
		store.client.HSet(ctx, directory, testWallet, bucket)
		store.client.Del(ctx, sourcePrefix+"wm:"+testWallet)
	})
	_, _, err := plugin.reserve(ctx, testTenant, holdPayload("request-1", true))
	must(t, err)

	// A wallet that is nowhere is reported at once, and a move that never ends stops at the timeout.
	missing := holdPayload("request-2", true)
	missing.WalletID = "wallet-none"
	if _, status, err := plugin.reserve(ctx, testTenant, missing); err == nil || status != http.StatusNotFound {
		t.Fatalf("missing wallet = %d, %v", status, err)
	}
	must(t, store.client.Rename(ctx, prefix+"w:"+testWallet, prefix+"wm:"+testWallet).Err())
	if _, status, err := plugin.reserve(ctx, testTenant, holdPayload("request-3", true)); err == nil || status != http.StatusServiceUnavailable {
		t.Fatalf("stalled move = %d, %v", status, err)
	}
}

func TestFundingComesFromTheResolver(t *testing.T) {
	t.Parallel()
	var reserves []reserveRequest
	var releases int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/release") {
			releases++
			_, _ = w.Write([]byte(`{}`))
			return
		}
		var body reserveRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		reserves = append(reserves, body)
		_, _ = w.Write([]byte(`{"id":"hold-` + strconv.Itoa(len(reserves)) + `"}`))
	}))
	defer server.Close()
	rate, allowOverage := 0.001, false
	plugin, err := Init(&Config{
		BaseURL: server.URL, AllowOverage: &allowOverage,
		ModelEstimates: map[string]ModelEstimate{
			"openai/a": {InputCostPerToken: &rate, OutputCostPerToken: &rate, MaxOutputTokens: 1},
			"openai/b": {InputCostPerToken: &rate, OutputCostPerToken: &rate, MaxOutputTokens: 1},
		},
		TenantFunding: map[string]TenantFunding{testTenant: {AccountID: "static", WalletID: "static"}},
	}, nil, bifrost.NewNoOpLogger())
	must(t, err)
	plugin.SetFundingResolver(fundingFunc(func(orgID, _, model string) (string, string, bool, error) {
		switch orgID {
		case "org-postpaid":
			return "", "", false, nil
		case "org-broken":
			return "", "", false, errors.New("no account")
		}
		return "account-" + orgID, "wallet-" + model, true, nil
	}))
	call := func(ctx *schemas.BifrostContext, model string) *schemas.LLMPluginShortCircuit {
		_, shortCircuit, err := plugin.PreLLMHook(ctx, &schemas.BifrostRequest{
			ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: model}})
		must(t, err)
		return shortCircuit
	}
	contextFor := func(orgID string) *schemas.BifrostContext {
		ctx := schemas.NewBifrostContextWithValue(context.Background(), schemas.NoDeadline, schemas.BifrostContextKeyRequestID, "request-"+orgID)
		ctx.SetValue(schemas.BifrostContextKeyTenantID, testTenant)
		ctx.SetValue(schemas.BifrostContextKeyGovernanceOrgID, orgID)
		return ctx
	}

	ctx := contextFor("org-1")
	if call(ctx, "a") != nil || len(reserves) != 1 || reserves[0].AccountID != "account-org-1" ||
		reserves[0].WalletID != "wallet-a" || reserves[0].AllowOverage {
		t.Fatalf("reserves = %+v", reserves)
	}
	// A fallback with the same price that is billed to another wallet needs a hold there.
	if call(ctx, "b") != nil || releases != 1 || len(reserves) != 2 || reserves[1].WalletID != "wallet-b" {
		t.Fatalf("after fallback: releases = %d, reserves = %+v", releases, reserves)
	}
	if call(contextFor("org-postpaid"), "a") != nil || len(reserves) != 2 {
		t.Fatalf("a postpaid account must pass without a hold: %+v", reserves)
	}
	if call(contextFor("org-broken"), "a") == nil || call(contextFor(""), "a") == nil || len(reserves) != 2 {
		t.Fatalf("an unresolved wallet must block the request: %+v", reserves)
	}
}

func TestWalletOpsScriptMatchesMPilot(t *testing.T) {
	source, err := os.ReadFile("../../../mpilotv2/backend/base/src/main/resources/lua/balance/wallet-ops.lua")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("mpilotv2 is not checked out next to ai-gateway")
	}
	must(t, err)
	if string(source) != walletOpsScript {
		t.Fatal("wallet-ops.lua differs from MPilot's; copy it from there")
	}
}
