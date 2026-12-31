package billingreservation

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

type failingPublisher struct{ calls atomic.Int32 }

func (f *failingPublisher) PublishBalance(context.Context, string, string, []byte) error {
	f.calls.Add(1)
	return errors.New("kafka is down")
}

func prepaidCall(t *testing.T, plugin *Plugin, requestID string) (*schemas.BifrostContext, *schemas.LLMPluginShortCircuit) {
	t.Helper()
	ctx := schemas.NewBifrostContextWithValue(context.Background(), schemas.NoDeadline, schemas.BifrostContextKeyRequestID, requestID)
	ctx.SetValue(schemas.BifrostContextKeyTenantID, testTenant)
	_, shortCircuit, err := plugin.PreLLMHook(ctx, &schemas.BifrostRequest{
		ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "a"}})
	must(t, err)
	return ctx, shortCircuit
}

func TestPrepaidRequestPassesWithItsHoldWhileKafkaIsDown(t *testing.T) {
	t.Parallel()
	rate := 0.0001
	plugin, recorder := newRedisPlugin(t, Config{
		DefaultInputTokens: 10_000,
		ModelEstimates: map[string]ModelEstimate{
			"openai/a": {InputCostPerToken: &rate, OutputCostPerToken: &rate, MaxOutputTokens: 10_000}},
		TenantFunding: map[string]TenantFunding{testTenant: {AccountID: testAccount, WalletID: testWallet}},
	})
	store := plugin.redisHolds
	_, prefix := seedWallet(t, store)
	kafka := &failingPublisher{}
	plugin.SetBalanceEventPublisher(kafka)

	ctx, shortCircuit := prepaidCall(t, plugin, "request-1")
	if shortCircuit != nil {
		t.Fatalf("rejected: %+v", shortCircuit.Error)
	}
	held := reserved(t, store, prefix+"w:"+testWallet)
	if held == "0" {
		t.Fatal("the hold was given up")
	}
	hold := ctx.Value(reservationContextKey).(*reservation)
	key := store.bucketPrefix(testTenant, -1) + unsentHoldsKey
	var create balanceUpdateMessage
	must(t, json.Unmarshal([]byte(store.client.HGet(ctx, key, hold.ID+":CREATE").Val()), &create))
	if create.WalletID != testWallet || create.HoldChanges[0].RequestID != "request-1" || create.HoldChanges[0].ExpiresAtMillis == nil {
		t.Fatalf("kept update = %+v", create)
	}
	if ttl := store.client.TTL(ctx, key).Val(); ttl <= 0 {
		t.Fatalf("ttl = %v", ttl)
	}

	// The next update does not wait for Kafka, and a failed call still returns the money.
	calls := kafka.calls.Load()
	_, _, err := plugin.PostLLMHook(ctx, nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "provider failed"}})
	must(t, err)
	if kafka.calls.Load() != calls {
		t.Fatal("Kafka was asked again during the pause")
	}
	if got := reserved(t, store, prefix+"w:"+testWallet); got != "0" {
		t.Fatalf("reserved after release = %s", got)
	}
	if !store.client.HExists(ctx, key, hold.ID+":RELEASE").Val() {
		t.Fatal("the release was not kept")
	}

	// The balance still limits requests, and Kafka is used again after the pause.
	if _, _, err := plugin.reserve(ctx, testTenant, reserveRequest{AccountID: testAccount, WalletID: testWallet,
		RequestID: "too-much", Amount: "10.01", TTLSeconds: 60}); err == nil {
		t.Fatal("a hold above the balance was accepted")
	}
	plugin.SetBalanceEventPublisher(recorder)
	plugin.kafkaPausedUntil.Store(testTenant, time.Now().Add(-time.Second))
	if _, _, err := plugin.reserve(ctx, testTenant, holdPayload("request-2", true)); err != nil {
		t.Fatal(err)
	}
	if len(recorder.messages) != 1 {
		t.Fatalf("published %d updates after the pause, want 1", len(recorder.messages))
	}
}

func TestHoldIsGivenUpWhenItsUpdateCannotBeKeptEither(t *testing.T) {
	t.Parallel()
	plugin, _ := newRedisPlugin(t, Config{})
	store := plugin.redisHolds
	_, prefix := seedWallet(t, store)
	plugin.SetBalanceEventPublisher(&failingPublisher{})
	// A key of another type makes every write to the hash fail.
	must(t, store.client.Set(context.Background(), store.bucketPrefix(testTenant, -1)+unsentHoldsKey, "x", 0).Err())
	if _, _, err := plugin.reserve(context.Background(), testTenant, holdPayload("request-1", true)); err == nil {
		t.Fatal("the hold was confirmed although Postgres will never hear of it")
	}
	if got := reserved(t, store, prefix+"w:"+testWallet); got != "0" {
		t.Fatalf("reserved = %s, want 0", got)
	}
}
