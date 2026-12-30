package governance

import (
	"context"
	"net"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	liveTenant  = "tenant-live"
	liveAccount = "account-live"
	liveParent  = "account-live-parent"
	liveBuckets = 48
)

type liveFixture struct {
	t       *testing.T
	client  *redis.Client
	server  *exec.Cmd
	store   *LocalGovernanceStore
	plugin  *GovernancePlugin
	checker *BudgetResolver
}

// newLiveFixture runs a private redis-server and a store whose cached amounts are all "nothing spent, funds left".
func newLiveFixture(t *testing.T) *liveFixture {
	t.Helper()
	binary, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	_, port, _ := net.SplitHostPort(address)
	server := exec.Command(binary, "--port", port, "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", t.TempDir())
	require.NoError(t, server.Start())
	t.Cleanup(func() { _ = server.Process.Kill(); _ = server.Wait() })
	client := redis.NewClient(&redis.Options{Addr: address})
	t.Cleanup(func() { _ = client.Close() })
	require.Eventually(t, func() bool { return client.Ping(context.Background()).Err() == nil }, 5*time.Second, 20*time.Millisecond)

	logger := NewMockLogger()
	cache, err := newRedisGovernanceCache(RedisCacheConfig{Address: address}, logger)
	require.NoError(t, err)
	t.Cleanup(cache.stop)
	store, err := NewLocalGovernanceStore(context.Background(), logger, nil, &configstore.GovernanceConfig{}, nil)
	require.NoError(t, err)
	store.tenantID, store.liveBalanceReader = liveTenant, cache

	active, approved, org, account, parent, external := true, approvedWalletStatusID, "org-live", liveAccount, liveParent, "ext"
	service, user := "service-live", "user-live"
	available := 100.0
	store.applyGovernanceRefreshDelta(context.Background(), &configstore.GovernanceRefreshDelta{
		Providers: []configstoreTables.TableProvider{{ID: "provider-live", Name: "openai"}},
		Accounts: []configstoreTables.TableAccount{
			{ID: account, CustomerOrganizationID: &org, IsPrepaid: true, ParentAccount: &parent, ExternalID: &external},
			{ID: parent},
		},
		Wallets: []configstoreTables.TableWallet{{ID: "wallet-live", AccountID: &account, IsActive: &active,
			ApprovalStatus: &approved, Balance: 100, AvailableBalance: &available}},
		ConfigModels: []configstoreTables.TableModel{
			{ID: "m1", ProviderID: "provider-live", ProviderName: "openai", Name: "gpt", ServiceID: &service}},
		BudgetUsages: []configstoreTables.TableBudgetUsage{
			{ID: "budget-account", AccountID: &account, MaxLimit: 10},
			{ID: "budget-parent", AccountID: &parent, MaxLimit: 10},
			{ID: "budget-user", UserID: &user, ScopedAccountID: &account, MaxLimit: 10},
			{ID: "budget-soft", ServiceID: &service, ScopedAccountID: &account, MaxLimit: 10, SoftLimit: true},
			{ID: "budget-legacy", ServiceID: &service, MaxLimit: 10},
			{ID: "budget-other-user", UserID: &external, ScopedAccountID: &account, MaxLimit: 10},
		},
	})
	plugin, err := InitFromStore(context.Background(), &Config{IsVkMandatory: boolPtr(false)}, logger, store, nil, nil, nil, nil)
	require.NoError(t, err)

	fixture := &liveFixture{t: t, client: client, server: server, store: store, plugin: plugin,
		checker: NewBudgetResolver(store, nil, logger, nil)}
	fixture.setLayout(strconv.Itoa(liveBuckets))
	fixture.set(liveAccount, "w:wallet-live", "bal", 100_000_000, "res", 0)
	return fixture
}

func (f *liveFixture) setLayout(value string) {
	require.NoError(f.t, f.client.Set(context.Background(), "mpilot:rcounter:{"+liveTenant+"}:seeded", value, 0).Err())
}

func (f *liveFixture) set(accountID, key string, fields ...any) {
	bucket := strconv.Itoa(crc16XMODEM(accountID) % liveBuckets)
	require.NoError(f.t, f.client.HSet(context.Background(), "mpilot:rcounter:{"+liveTenant+":"+bucket+"}:"+key, fields...).Err())
}

func (f *liveFixture) newContext() *schemas.BifrostContext {
	ctx := schemas.NewBifrostContextWithValue(context.Background(), schemas.NoDeadline, schemas.BifrostContextKeyRequestID, "request-1")
	ctx.SetValue(schemas.BifrostContextKeyGovernanceOrgID, "org-live")
	return ctx
}

func (f *liveFixture) check(ctx *schemas.BifrostContext) Decision {
	return f.checker.EvaluateBudgetUsageRequest(ctx, &EvaluationRequest{Provider: "openai", Model: "gpt", UserID: "user-live"}, nil).Decision
}

func TestEveryRequestIsCheckedAgainstTheLiveAmounts(t *testing.T) {
	f := newLiveFixture(t)
	require.Equal(t, DecisionAllow, f.check(f.newContext()))

	for _, budget := range []struct{ id, owner string }{
		{"budget-account", liveAccount}, {"budget-parent", liveParent}, {"budget-user", liveAccount},
	} {
		f.set(budget.owner, "b:"+budget.id, "cur", 10_000_000, "ps", 0)
		assert.Equal(t, DecisionBudgetExceeded, f.check(f.newContext()), "%s is used up in Redis only", budget.id)
		f.set(budget.owner, "b:"+budget.id, "cur", 9_999_999)
		assert.Equal(t, DecisionAllow, f.check(f.newContext()), "%s has funds again", budget.id)
	}

	f.set(liveAccount, "b:budget-soft", "cur", 20_000_000, "ps", 0)
	assert.Equal(t, DecisionAllow, f.check(f.newContext()), "a soft limit never blocks")

	f.set(liveAccount, "w:wallet-live", "bal", 5_000_000, "res", 5_000_000)
	assert.Equal(t, DecisionWalletInsufficient, f.check(f.newContext()), "other requests hold the whole balance")
	f.set(liveAccount, "h:wallet-live:request-1", "st", "ACTIVE", "amt", 5_000_000)
	assert.Equal(t, DecisionAllow, f.check(f.newContext()), "the funds this request holds itself count as available")
}

func TestHoldsGoOnTheHardBudgetsOfTheRequest(t *testing.T) {
	f := newLiveFixture(t)
	ctx := f.newContext()
	require.Equal(t, DecisionAllow, f.check(ctx))

	accountID, budgets := f.plugin.ResolveBudgetHolds(ctx)
	assert.Equal(t, liveAccount, accountID)
	require.Len(t, budgets, 2)
	assert.ElementsMatch(t, []string{"budget-account", "budget-user"}, budgets[liveAccount])
	assert.Equal(t, []string{"budget-parent"}, budgets[liveParent])
}

func TestLiveAmountsFollowALayoutChange(t *testing.T) {
	f := newLiveFixture(t)
	require.Equal(t, DecisionAllow, f.check(f.newContext()))

	f.setLayout("1")
	require.NoError(t, f.client.HSet(context.Background(), "mpilot:rcounter:{"+liveTenant+"}:b:budget-account", "cur", 10_000_000, "ps", 0).Err())
	assert.Equal(t, DecisionBudgetExceeded, f.check(f.newContext()))

	f.setLayout("migrating:1")
	assert.Equal(t, DecisionAllow, f.check(f.newContext()), "the cached amounts are used while keys move")
}

func TestRequestsPassAndAreMarkedDuringAnOutage(t *testing.T) {
	f := newLiveFixture(t)
	f.set(liveAccount, "b:budget-account", "cur", 10_000_000, "ps", 0)
	require.Equal(t, DecisionBudgetExceeded, f.check(f.newContext()))
	require.NoError(t, f.server.Process.Kill())
	_ = f.server.Wait()

	ctx := f.newContext()
	started := time.Now()
	assert.Equal(t, DecisionAllow, f.check(ctx))
	assert.Less(t, time.Since(started), 2*liveBalanceTimeout)
	assert.NotEmpty(t, balanceUncheckedReason(ctx))
	assert.NotEmpty(t, snapshotInferenceUsage(ctx, nil, "openai", "gpt", schemas.ChatCompletionRequest, "", "request-1", "", true, true).BalanceUnchecked)
	_, budgets := f.plugin.ResolveBudgetHolds(ctx)
	assert.Empty(t, budgets)

	missingModel := f.checker.EvaluateBudgetUsageRequest(f.newContext(), &EvaluationRequest{Provider: "openai", Model: "unknown"}, nil)
	assert.Equal(t, DecisionMissingServiceID, missingModel.Decision, "configuration is still enforced")
}

func TestATenantOnPostgresAmountsIsCheckedDuringAnOutage(t *testing.T) {
	f := newLiveFixture(t)
	require.NoError(t, f.client.Del(context.Background(), "mpilot:rcounter:{"+liveTenant+"}:seeded").Err())
	require.Equal(t, DecisionAllow, f.check(f.newContext()))
	require.NoError(t, f.server.Process.Kill())
	_ = f.server.Wait()

	account := liveAccount
	f.store.budgetUsages.Store("budget-account", &configstoreTables.TableBudgetUsage{ID: "budget-account", AccountID: &account, MaxLimit: 10, CurrentUsage: 10})
	ctx := f.newContext()
	assert.Equal(t, DecisionBudgetExceeded, f.check(ctx))
	assert.Empty(t, balanceUncheckedReason(ctx))
}

func TestAMissingPermissionIsNotAnOutage(t *testing.T) {
	f := newLiveFixture(t)
	require.NoError(t, f.client.Do(context.Background(), "ACL", "SETUSER", "default", "-hmget").Err())
	account := liveAccount
	f.store.budgetUsages.Store("budget-account", &configstoreTables.TableBudgetUsage{ID: "budget-account", AccountID: &account, MaxLimit: 10, CurrentUsage: 10})
	ctx := f.newContext()
	assert.Equal(t, DecisionBudgetExceeded, f.check(ctx), "the last loaded amounts are enforced")
	assert.Empty(t, balanceUncheckedReason(ctx))
}

func TestRoutingAndAlertsUseTheLiveSpend(t *testing.T) {
	f := newLiveFixture(t)
	periodStart := time.Now().UTC().Add(-time.Hour)
	organization, user := "org-live", "user-live"
	f.set(liveAccount, "b:budget-account", "cur", 8_000_000, "ps", periodStart.UnixMilli())
	vk := &configstoreTables.TableVirtualKey{ID: "vk", ScopeOrgID: &organization, UserID: &user}
	status := f.store.GetBudgetAndRateLimitStatus(f.newContext(), "gpt", "openai", vk, nil, nil, nil)
	assert.InDelta(t, 80, status.BudgetPercentUsed, 0.001)

	raw, _ := f.store.budgetUsages.Load("budget-account")
	cached := *raw.(*configstoreTables.TableBudgetUsage)
	cached.LastReset = &periodStart
	f.store.budgetUsages.Store("budget-account", &cached)
	targets := map[string][]*configstoreTables.TableAlertThreshold{"budget-account": nil, "wallet-live": nil}
	ctx, ok := f.store.withLiveAlertAmounts(context.Background(), targets)
	require.True(t, ok)
	live, _ := requestBalancesFrom(ctx).currentBudgetUsage(&cached)
	assert.InDelta(t, 8, live.CurrentUsage, 0.001)
	assert.Equal(t, budgetAlertPeriodKey(&cached), budgetAlertPeriodKey(live), "the same period must not alert twice")

	require.NoError(t, f.server.Process.Kill())
	_ = f.server.Wait()
	_, ok = f.store.withLiveAlertAmounts(context.Background(), targets)
	assert.False(t, ok, "an outage postpones the scan")
}
