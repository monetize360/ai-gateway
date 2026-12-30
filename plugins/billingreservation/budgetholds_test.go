package billingreservation

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
)

const (
	testParentAccount = "account-parent"
	testBudget        = "budget-1"
	testParentBudget  = "budget-parent"
)

// budgetResolver answers for one billing account, like the governance plugin does.
type budgetResolver struct {
	prepaid bool
	budgets map[string][]string

	mu        sync.Mutex
	unchecked []string
}

func (r *budgetResolver) ResolvePrepaidFunding(context.Context, string, string, string) (string, string, bool, error) {
	return testAccount, testWallet, r.prepaid, nil
}

func (r *budgetResolver) ResolveBudgetHolds(context.Context) (string, map[string][]string) {
	return testAccount, r.budgets
}

func (r *budgetResolver) MarkBalanceUnchecked(_ *schemas.BifrostContext, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unchecked = append(r.unchecked, reason)
}

// newBudgetPlugin prices "openai/cheap" at 2 and "openai/dear" at 4 per request.
func newBudgetPlugin(t *testing.T, resolver *budgetResolver) *Plugin {
	t.Helper()
	free, two, four := 0.0, 2.0, 4.0
	plugin, _ := newRedisPlugin(t, Config{DefaultInputTokens: 1, ModelEstimates: map[string]ModelEstimate{
		"openai/cheap": {InputCostPerToken: &free, OutputCostPerToken: &two, MaxOutputTokens: 1},
		"openai/dear":  {InputCostPerToken: &free, OutputCostPerToken: &four, MaxOutputTokens: 1},
		"openai/free":  {InputCostPerToken: &free, OutputCostPerToken: &free, MaxOutputTokens: 1},
	}})
	plugin.SetFundingResolver(resolver)
	return plugin
}

func budgetKey(store *redisHoldStore, accountID, budgetID string) string {
	return store.bucketPrefix(testTenant, accountBucket(accountID, store.bucketCount)) + "b:" + budgetID
}

func seedBudget(t *testing.T, store *redisHoldStore, accountID, budgetID string, maxLimit int) {
	t.Helper()
	ctx := context.Background()
	prefix := store.bucketPrefix(testTenant, accountBucket(accountID, store.bucketCount))
	must(t, store.client.Set(ctx, prefix+"seeded", store.bucketCount, 0).Err())
	must(t, store.client.HSet(ctx, prefix+"b:"+budgetID,
		"cur", 0, "max", maxLimit*microUnitsPerUnit, "soft", 0, "per", 0, "ps", 0).Err())
}

func held(t *testing.T, store *redisHoldStore, accountID, budgetID string) int {
	t.Helper()
	value, err := store.client.HGet(context.Background(), budgetKey(store, accountID, budgetID), "hld").Int()
	if err != nil {
		return 0
	}
	return value / microUnitsPerUnit
}

func budgetContext(requestID string) *schemas.BifrostContext {
	ctx := schemas.NewBifrostContextWithValue(context.Background(), schemas.NoDeadline, schemas.BifrostContextKeyRequestID, requestID)
	ctx.SetValue(schemas.BifrostContextKeyTenantID, testTenant)
	ctx.SetValue(schemas.BifrostContextKeyGovernanceOrgID, "org-1")
	return ctx
}

func preHook(t *testing.T, plugin *Plugin, ctx *schemas.BifrostContext, model string) *schemas.BifrostError {
	t.Helper()
	_, shortCircuit, err := plugin.PreLLMHook(ctx, &schemas.BifrostRequest{
		ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: model}})
	must(t, err)
	if shortCircuit == nil {
		return nil
	}
	return shortCircuit.Error
}

func failRequest(t *testing.T, plugin *Plugin, ctx *schemas.BifrostContext) {
	t.Helper()
	_, _, err := plugin.PostLLMHook(ctx, nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "provider failed"}})
	must(t, err)
}

func TestConcurrentRequestsCannotPassABudgetTogether(t *testing.T) {
	t.Parallel()
	// Postpaid: the budget is the only limit.
	plugin := newBudgetPlugin(t, &budgetResolver{budgets: map[string][]string{testAccount: {testBudget}}})
	seedBudget(t, plugin.redisHolds, testAccount, testBudget, 10)

	var admitted atomic.Int32
	var group sync.WaitGroup
	for i := range 30 {
		group.Go(func() {
			rejection := preHook(t, plugin, budgetContext("request-"+strconv.Itoa(i)), "cheap")
			if rejection == nil {
				admitted.Add(1)
			} else if *rejection.StatusCode != 402 || !*rejection.AllowFallbacks {
				t.Errorf("rejection = %+v", rejection)
			}
		})
	}
	group.Wait()
	if admitted.Load() != 5 || held(t, plugin.redisHolds, testAccount, testBudget) != 10 {
		t.Fatalf("admitted = %d, held = %d", admitted.Load(), held(t, plugin.redisHolds, testAccount, testBudget))
	}
}

func TestBudgetHoldFollowsTheRequest(t *testing.T) {
	t.Parallel()
	resolver := &budgetResolver{prepaid: true, budgets: map[string][]string{
		testAccount: {testBudget}, testParentAccount: {testParentBudget}}}
	plugin := newBudgetPlugin(t, resolver)
	store := plugin.redisHolds
	seedWallet(t, store)
	seedBudget(t, store, testAccount, testBudget, 10)
	seedBudget(t, store, testParentAccount, testParentBudget, 10)
	expectHeld := func(step string, own, parent int) {
		t.Helper()
		if gotOwn, gotParent := held(t, store, testAccount, testBudget), held(t, store, testParentAccount, testParentBudget); gotOwn != own || gotParent != parent {
			t.Fatalf("%s: held %d and %d, want %d and %d", step, gotOwn, gotParent, own, parent)
		}
	}

	ctx := budgetContext("request-1")
	if rejection := preHook(t, plugin, ctx, "cheap"); rejection != nil {
		t.Fatal(rejection.Error.Message)
	}
	expectHeld("first attempt", 2, 2)

	ctx.SetValue(schemas.BifrostContextKeyFallbackCount, 1)
	failRequest(t, plugin, ctx)
	expectHeld("failed attempt with a fallback left", 2, 2)

	preHook(t, plugin, ctx, "dear")
	expectHeld("dearer fallback", 4, 4)

	resolver.budgets = map[string][]string{testAccount: {testBudget}}
	preHook(t, plugin, ctx, "dear")
	expectHeld("fallback that does not count toward the parent budget", 4, 0)

	ctx.SetValue(schemas.BifrostContextKeyFallbackCount, 0)
	failRequest(t, plugin, ctx)
	expectHeld("terminal failure", 0, 0)
	if got := reserved(t, store, store.bucketPrefix(testTenant, accountBucket(testAccount, store.bucketCount))+"w:"+testWallet); got != "0" {
		t.Fatalf("wallet still reserves %s", got)
	}
}

func TestARefusedParentBudgetLeavesNoHold(t *testing.T) {
	t.Parallel()
	plugin := newBudgetPlugin(t, &budgetResolver{prepaid: true, budgets: map[string][]string{
		testAccount: {testBudget}, testParentAccount: {testParentBudget}}})
	store := plugin.redisHolds
	_, prefix := seedWallet(t, store)
	seedBudget(t, store, testAccount, testBudget, 10)
	seedBudget(t, store, testParentAccount, testParentBudget, 1)

	if rejection := preHook(t, plugin, budgetContext("request-1"), "cheap"); rejection == nil || *rejection.Type != "budget_exceeded" {
		t.Fatalf("rejection = %+v", rejection)
	}
	if held(t, store, testAccount, testBudget) != 0 || held(t, store, testParentAccount, testParentBudget) != 0 ||
		reserved(t, store, prefix+"w:"+testWallet) != "0" {
		t.Fatal("a refused request still holds funds")
	}
}

func TestARefusedWalletReleasesTheBudgetHold(t *testing.T) {
	t.Parallel()
	plugin := newBudgetPlugin(t, &budgetResolver{prepaid: true, budgets: map[string][]string{testAccount: {testBudget}}})
	store := plugin.redisHolds
	_, prefix := seedWallet(t, store)
	seedBudget(t, store, testAccount, testBudget, 10)
	must(t, store.client.HSet(context.Background(), prefix+"w:"+testWallet, "bal", 1, "avail", 1).Err())

	ctx := budgetContext("request-1")
	if preHook(t, plugin, ctx, "cheap") == nil {
		t.Fatal("an empty wallet must refuse the request")
	}
	failRequest(t, plugin, ctx) // core runs the post hook of a plugin that refused the request
	if got := held(t, store, testAccount, testBudget); got != 0 {
		t.Fatalf("held = %d", got)
	}
}

func TestAPostpaidRequestWithoutAPricePasses(t *testing.T) {
	t.Parallel()
	plugin := newBudgetPlugin(t, &budgetResolver{budgets: map[string][]string{testAccount: {testBudget}}})
	seedBudget(t, plugin.redisHolds, testAccount, testBudget, 1)
	for _, model := range []string{"free", "unknown"} {
		if rejection := preHook(t, plugin, budgetContext("request-"+model), model); rejection != nil {
			t.Fatalf("%s: %s", model, rejection.Error.Message)
		}
	}
}

// hangingRedis accepts connections and never answers.
func hangingRedis(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = connection.Close() })
		}
	}()
	return listener.Addr().String()
}

func TestRequestsPassAndAreMarkedWhenRedisIsUnreachable(t *testing.T) {
	t.Parallel()
	addresses := map[string]string{"refused": "127.0.0.1:1", "hanging": hangingRedis(t)}
	budgets := map[string]map[string][]string{"wallet only": nil, "with budget": {testAccount: {testBudget}}}
	for name, address := range addresses {
		for kind, budgetsByAccount := range budgets {
			t.Run(name+" "+kind, func(t *testing.T) {
				t.Parallel()
				rate := 1.0
				failClosed := true
				plugin, err := Init(&Config{BaseURL: "http://127.0.0.1:1", TimeoutMS: 200, FailClosed: &failClosed,
					BalanceRedis: &BalanceRedisConfig{Address: schemas.NewEnvVar(address)},
					ModelEstimates: map[string]ModelEstimate{
						"openai/cheap": {InputCostPerToken: &rate, OutputCostPerToken: &rate, MaxOutputTokens: 1}},
				}, nil, bifrost.NewNoOpLogger())
				must(t, err)
				t.Cleanup(func() { _ = plugin.Cleanup() })
				plugin.SetBalanceEventPublisher(&balanceRecorder{})
				resolver := &budgetResolver{prepaid: true, budgets: budgetsByAccount}
				plugin.SetFundingResolver(resolver)

				started := time.Now()
				if rejection := preHook(t, plugin, budgetContext("request-1"), "cheap"); rejection != nil {
					t.Fatalf("rejected: %s", rejection.Error.Message)
				}
				if elapsed := time.Since(started); elapsed > time.Second {
					t.Fatalf("the request waited %s", elapsed)
				}
				if len(resolver.unchecked) != 1 {
					t.Fatalf("unchecked = %v", resolver.unchecked)
				}
			})
		}
	}
}

func TestAnErrorReplyIsNotAnOutage(t *testing.T) {
	t.Parallel()
	resolver := &budgetResolver{budgets: map[string][]string{testAccount: {testBudget}}}
	plugin := newBudgetPlugin(t, resolver)
	store := plugin.redisHolds
	seedBudget(t, store, testAccount, testBudget, 10)
	must(t, store.client.Do(context.Background(), "ACL", "SETUSER", "default", "-@scripting").Err())
	if preHook(t, plugin, budgetContext("request-1"), "cheap") == nil || len(resolver.unchecked) != 0 {
		t.Fatal("a missing permission must follow fail_closed")
	}
}

func TestBudgetHoldsScriptMatchesMPilot(t *testing.T) {
	source, err := os.ReadFile("../../../mpilotv2/backend/base/src/main/resources/lua/balance/budget-holds.lua")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("mpilotv2 is not checked out next to ai-gateway")
	}
	must(t, err)
	if string(source) != budgetHoldsScript {
		t.Fatal("budget-holds.lua differs from MPilot's; copy it from there")
	}
}
