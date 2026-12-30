package governance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/redis/go-redis/v9"
)

const (
	// liveBalanceTimeout bounds the Redis read of one request, including retries.
	liveBalanceTimeout = 250 * time.Millisecond
	// liveBalanceReadAttempts covers learning the tenant's bucket layout, then one change of it.
	liveBalanceReadAttempts = 3
	microUnitsPerUnit       = 1_000_000

	requestBalancesContextKey  schemas.BifrostContextKey = "bf-governance-request-balances"
	balanceUncheckedContextKey schemas.BifrostContextKey = "bf-governance-balance-unchecked"
)

// errLiveBalancesUnavailable means Redis did not answer. Requests then pass without an amount check.
var errLiveBalancesUnavailable = errors.New("live balances are unavailable")

// liveBalanceReader reads the wallet balances and budget spend MPilot keeps in Redis.
type liveBalanceReader interface {
	// readLiveBalances returns nil when the tenant's amounts are not kept in Redis. requestID may be empty.
	readLiveBalances(ctx context.Context, tenantID, requestID string,
		budgets []*configstoreTables.TableBudgetUsage, wallets []*configstoreTables.TableWallet) (*liveBalances, error)
}

// liveBalances maps the ids found in Redis to a copy of their cached row that carries the live amounts.
type liveBalances struct {
	budgets map[string]*configstoreTables.TableBudgetUsage
	wallets map[string]*configstoreTables.TableWallet
}

// requestBalances is what the amount checks of one attempt run on. It is kept on the request context.
type requestBalances struct {
	// unavailable is true when Redis did not answer, so amounts are not checked.
	unavailable bool
	live        *liveBalances
	// budgets are the rows that apply to the attempt, whatever their limit type.
	budgets          []*configstoreTables.TableBudgetUsage
	billingAccountID string
}

func requestBalancesFrom(ctx context.Context) *requestBalances {
	if bifrostCtx, ok := ctx.(*schemas.BifrostContext); ctx == nil || (ok && bifrostCtx == nil) {
		return nil
	}
	balances, _ := ctx.Value(requestBalancesContextKey).(*requestBalances)
	return balances
}

// currentBudgetUsage returns the row with its live spend, or the cached row when Redis does not have it.
// checkable is false when the spend cannot be known.
func (b *requestBalances) currentBudgetUsage(cached *configstoreTables.TableBudgetUsage) (usage *configstoreTables.TableBudgetUsage, checkable bool) {
	if b == nil {
		return cached, true
	}
	if b.unavailable {
		return cached, false
	}
	if b.live != nil && b.live.budgets[cached.ID] != nil {
		return b.live.budgets[cached.ID], true
	}
	return cached, true
}

// currentWallet is currentBudgetUsage for a wallet balance.
func (b *requestBalances) currentWallet(cached *configstoreTables.TableWallet) (wallet *configstoreTables.TableWallet, checkable bool) {
	if b == nil {
		return cached, true
	}
	if b.unavailable {
		return cached, false
	}
	if b.live != nil && b.live.wallets[cached.ID] != nil {
		return b.live.wallets[cached.ID], true
	}
	return cached, true
}

// LoadRequestBalances reads the live amounts of every budget and the prepaid wallet that apply to an
// attempt, in one round trip, and keeps them on the context for the checks that follow. When Redis does not
// answer, the request is marked as unchecked and is not checked again.
func (gs *LocalGovernanceStore) LoadRequestBalances(ctx *schemas.BifrostContext, request *EvaluationRequest, userIDs []string, orgID string) {
	if ctx == nil || request == nil {
		return
	}
	accountIDs := gs.BillingAccountIDs(orgID)
	balances := &requestBalances{budgets: gs.requestBudgetUsages(request.Model, request.Provider, userIDs, accountIDs)}
	var wallets []*configstoreTables.TableWallet
	if len(accountIDs) > 0 {
		balances.billingAccountID = accountIDs[0]
		if account := gs.loadAccount(accountIDs[0]); account != nil && account.IsPrepaid {
			serviceID := strings.TrimSpace(gs.ResolveConfigModelServiceID(request.Provider, request.Model))
			if wallet := gs.pickWalletForAccount(accountIDs[0], serviceID); wallet != nil {
				wallets = append(wallets, wallet)
			}
		}
	}
	gs.readRequestBalances(ctx, balances, wallets)
	ctx.SetValue(requestBalancesContextKey, balances)
}

// liveBudgetUsages returns the rows with their live spend, or the rows as they are when Redis does not have it.
// Routing uses it, so an outage never stops a routing rule from being evaluated.
func (gs *LocalGovernanceStore) liveBudgetUsages(ctx context.Context, usages []*configstoreTables.TableBudgetUsage) []*configstoreTables.TableBudgetUsage {
	bifrostCtx, ok := ctx.(*schemas.BifrostContext)
	if !ok || bifrostCtx == nil {
		return usages
	}
	balances := &requestBalances{budgets: usages}
	gs.readRequestBalances(bifrostCtx, balances, nil)
	current := make([]*configstoreTables.TableBudgetUsage, len(usages))
	for i, usage := range usages {
		current[i], _ = balances.currentBudgetUsage(usage)
	}
	return current
}

func (gs *LocalGovernanceStore) readRequestBalances(ctx *schemas.BifrostContext, balances *requestBalances, wallets []*configstoreTables.TableWallet) {
	if gs.liveBalanceReader == nil || (len(balances.budgets) == 0 && len(wallets) == 0) {
		return
	}
	if balanceUncheckedReason(ctx) != "" {
		balances.unavailable = true
		return
	}
	live, err := gs.liveBalanceReader.readLiveBalances(ctx, gs.tenantID,
		bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyRequestID), balances.budgets, wallets)
	switch {
	case errors.Is(err, errLiveBalancesUnavailable):
		balances.unavailable = true
		markBalanceUnchecked(ctx, err.Error())
		gs.logger.Warn("request passes without a budget and wallet check (tenant=%s): %v", gs.tenantID, err)
	case err != nil:
		// Redis answered with an error, for example a missing ACL rule. That is not an outage.
		gs.logger.Error("live balances of tenant %s cannot be read, checking the last loaded amounts: %v", gs.tenantID, err)
	default:
		balances.live = live
	}
}

// balanceUncheckedReason says why the request was let through without knowing its live amounts.
func balanceUncheckedReason(ctx context.Context) string {
	return bifrost.GetStringFromContext(ctx, balanceUncheckedContextKey)
}

func markBalanceUnchecked(ctx *schemas.BifrostContext, reason string) {
	if balanceUncheckedReason(ctx) == "" {
		ctx.SetValue(balanceUncheckedContextKey, reason)
	}
}

// MarkBalanceUnchecked records that the request passes although Redis could not confirm its funds. Its usage
// is then also stored in the tenant's BillingPipelineError table.
func (p *GovernancePlugin) MarkBalanceUnchecked(ctx *schemas.BifrostContext, reason string) {
	if ctx != nil {
		markBalanceUnchecked(ctx, reason)
	}
}

// ResolveBudgetHolds returns the billing account of the current attempt and the hard-limited budgets it counts
// toward, keyed by the account that owns them. It is empty when the attempt had no budget check.
func (p *GovernancePlugin) ResolveBudgetHolds(ctx context.Context) (billingAccountID string, budgetsByAccount map[string][]string) {
	balances := requestBalancesFrom(ctx)
	if balances == nil || balances.unavailable {
		return "", nil
	}
	budgetsByAccount = map[string][]string{}
	for _, usage := range balances.budgets {
		if usage.SoftLimit {
			continue
		}
		if ownerID := budgetOwnerAccountID(usage); ownerID != "" {
			budgetsByAccount[ownerID] = append(budgetsByAccount[ownerID], usage.ID)
		}
	}
	return balances.billingAccountID, budgetsByAccount
}

// budgetOwnerAccountID is the account whose bucket holds the budget in Redis. Older rows have none and are not
// kept in Redis.
func budgetOwnerAccountID(usage *configstoreTables.TableBudgetUsage) string {
	for _, accountID := range []*string{usage.AccountID, usage.ScopedAccountID} {
		if accountID != nil && strings.TrimSpace(*accountID) != "" {
			return strings.TrimSpace(*accountID)
		}
	}
	return ""
}

// requestBudgetUsages returns every budget a request counts toward: the model's service, the provider, the
// users, the org units above them and the billing accounts.
func (gs *LocalGovernanceStore) requestBudgetUsages(model string, provider schemas.ModelProvider, userIDs, accountIDs []string) []*configstoreTables.TableBudgetUsage {
	serviceID := strings.TrimSpace(gs.ResolveConfigModelServiceID(provider, model))
	providerID := strings.TrimSpace(gs.ResolveConfigProviderID(provider))
	var orgUnitIDs []string
	for _, userID := range userIDs {
		orgUnitIDs = append(orgUnitIDs, gs.orgUnitHierarchyIDs(gs.orgUnitIDForUser(userID))...)
	}
	matches := func(id *string, wanted ...string) bool {
		return id != nil && *id != "" && slices.Contains(wanted, *id)
	}
	var usages []*configstoreTables.TableBudgetUsage
	gs.budgetUsages.Range(func(_, value any) bool {
		usage, ok := value.(*configstoreTables.TableBudgetUsage)
		if !ok || usage == nil {
			return true
		}
		if matches(usage.AccountID, accountIDs...) || (budgetAppliesToAccounts(usage, accountIDs) &&
			(matches(usage.ServiceID, serviceID) || matches(usage.ProviderID, providerID) ||
				matches(usage.UserID, userIDs...) || matches(usage.OrgUnitID, orgUnitIDs...))) {
			usages = append(usages, usage)
		}
		return true
	})
	return usages
}

// withLiveAlertAmounts returns a context that carries the live amounts of every alert target. ok is false when
// Redis does not answer, and the scan is then left to the next round.
func (gs *LocalGovernanceStore) withLiveAlertAmounts(ctx context.Context, targets map[string][]*configstoreTables.TableAlertThreshold) (_ context.Context, ok bool) {
	if gs.liveBalanceReader == nil {
		return ctx, true
	}
	var budgets []*configstoreTables.TableBudgetUsage
	var wallets []*configstoreTables.TableWallet
	for targetID := range targets {
		if value, found := gs.budgetUsages.Load(targetID); found {
			if usage, isUsage := value.(*configstoreTables.TableBudgetUsage); isUsage && usage != nil {
				budgets = append(budgets, usage)
			}
		}
		if value, found := gs.wallets.Load(targetID); found {
			if wallet, isWallet := value.(*configstoreTables.TableWallet); isWallet && wallet != nil {
				wallets = append(wallets, wallet)
			}
		}
	}
	live, err := gs.liveBalanceReader.readLiveBalances(ctx, gs.tenantID, "", budgets, wallets)
	if errors.Is(err, errLiveBalancesUnavailable) {
		gs.logger.Warn("billing alerts of tenant %s are not evaluated this round: %v", gs.tenantID, err)
		return ctx, false
	}
	if err != nil {
		gs.logger.Error("live balances of tenant %s cannot be read, alerting on the last loaded amounts: %v", gs.tenantID, err)
	}
	return context.WithValue(ctx, requestBalancesContextKey, &requestBalances{live: live}), true
}

// readLiveBalances implements liveBalanceReader. MPilot stores the bucket count of a tenant in its "seeded"
// key; it is remembered here and read again with every call, so a change is noticed in the same call.
func (c *redisGovernanceCache) readLiveBalances(
	ctx context.Context, tenantID, requestID string,
	budgets []*configstoreTables.TableBudgetUsage, wallets []*configstoreTables.TableWallet,
) (*liveBalances, error) {
	ctx, cancel := context.WithTimeout(ctx, liveBalanceTimeout)
	defer cancel()
	for range liveBalanceReadAttempts {
		remembered, known := c.balanceLayouts.Load(tenantID)
		layout, _ := remembered.(string)
		read := c.newLiveBalanceRead(tenantID, layout)
		read.queue(ctx, requestID, budgets, wallets)
		_, _ = read.pipe.Exec(ctx) // every command is checked below
		if err := read.err(); err != nil {
			if known && layout == "" && errors.Is(err, errLiveBalancesUnavailable) {
				return nil, nil // Postgres owns the amounts of this tenant, so an outage does not hide them.
			}
			return nil, err
		}
		current := read.seeded.Val()
		if !known || current != layout {
			c.balanceLayouts.Store(tenantID, current)
			if bucketCountOfLayout(current) > 0 {
				continue
			}
		}
		if bucketCountOfLayout(current) <= 0 {
			return nil, nil
		}
		return read.result(), nil
	}
	return nil, fmt.Errorf("the balance layout of tenant %s keeps changing", tenantID)
}

// bucketCountOfLayout is 0 for a tenant that is not in Redis, or whose keys are being moved to another count.
func bucketCountOfLayout(layout string) int {
	count, err := strconv.Atoi(layout)
	if err != nil {
		return 0
	}
	return count
}

type liveBudgetRead struct {
	cached *configstoreTables.TableBudgetUsage
	fields *redis.SliceCmd
}

type liveWalletRead struct {
	cached  *configstoreTables.TableWallet
	fields  *redis.SliceCmd
	ownHold *redis.SliceCmd
}

type liveBalanceRead struct {
	pipe         redis.Pipeliner
	seeded       *redis.StringCmd
	tenantPrefix string // "<prefix>:{<tenant>" without the closing brace
	bucketCount  int
	budgets      []liveBudgetRead
	wallets      []liveWalletRead
}

func (c *redisGovernanceCache) newLiveBalanceRead(tenantID, layout string) *liveBalanceRead {
	return &liveBalanceRead{
		pipe:         c.client.Pipeline(),
		tenantPrefix: c.balancePrefix + ":{" + tenantID,
		bucketCount:  bucketCountOfLayout(layout),
	}
}

func (r *liveBalanceRead) queue(ctx context.Context, requestID string, budgets []*configstoreTables.TableBudgetUsage, wallets []*configstoreTables.TableWallet) {
	r.seeded = r.pipe.Get(ctx, r.tenantPrefix+"}:seeded")
	if r.bucketCount <= 0 {
		return
	}
	for _, usage := range budgets {
		if ownerID := budgetOwnerAccountID(usage); ownerID != "" {
			r.budgets = append(r.budgets, liveBudgetRead{
				cached: usage, fields: r.pipe.HMGet(ctx, r.bucketPrefix(ownerID)+"b:"+usage.ID, "cur", "ps")})
		}
	}
	for _, wallet := range wallets {
		if wallet.AccountID == nil {
			continue
		}
		prefix := r.bucketPrefix(*wallet.AccountID)
		read := liveWalletRead{cached: wallet, fields: r.pipe.HMGet(ctx, prefix+"w:"+wallet.ID, "bal", "res")}
		if requestID != "" {
			read.ownHold = r.pipe.HMGet(ctx, prefix+"h:"+wallet.ID+":"+requestID, "st", "amt")
		}
		r.wallets = append(r.wallets, read)
	}
}

func (r *liveBalanceRead) bucketPrefix(accountID string) string {
	if r.bucketCount <= 1 {
		return r.tenantPrefix + "}:"
	}
	return r.tenantPrefix + ":" + strconv.Itoa(crc16XMODEM(accountID)%r.bucketCount) + "}:"
}

func (r *liveBalanceRead) err() error {
	failures := []error{r.seeded.Err()}
	for _, budget := range r.budgets {
		failures = append(failures, budget.fields.Err())
	}
	for _, wallet := range r.wallets {
		failures = append(failures, wallet.fields.Err())
		if wallet.ownHold != nil {
			failures = append(failures, wallet.ownHold.Err())
		}
	}
	var answered error
	for _, err := range failures {
		if err == nil || errors.Is(err, redis.Nil) {
			continue
		}
		if redisUnavailable(err) {
			return fmt.Errorf("%w: %v", errLiveBalancesUnavailable, err)
		}
		answered = err
	}
	return answered
}

func (r *liveBalanceRead) result() *liveBalances {
	live := &liveBalances{
		budgets: make(map[string]*configstoreTables.TableBudgetUsage, len(r.budgets)),
		wallets: make(map[string]*configstoreTables.TableWallet, len(r.wallets)),
	}
	for _, read := range r.budgets {
		spend, found := microField(read.fields.Val(), 0)
		if !found {
			continue
		}
		usage := *read.cached
		usage.CurrentUsage = float64(spend) / microUnitsPerUnit
		// Redis keeps milliseconds. The cached value stays when it is the same instant, because alerts are
		// deduplicated by the exact period start.
		if start, _ := microField(read.fields.Val(), 1); start > 0 && (usage.LastReset == nil || usage.LastReset.UnixMilli() != start) {
			lastReset := time.UnixMilli(start).UTC()
			usage.LastReset = &lastReset
		}
		live.budgets[usage.ID] = &usage
	}
	for _, read := range r.wallets {
		balance, found := microField(read.fields.Val(), 0)
		if !found {
			continue
		}
		reserved, _ := microField(read.fields.Val(), 1)
		available := balance - reserved
		if read.ownHold != nil && len(read.ownHold.Val()) == 2 && read.ownHold.Val()[0] == "ACTIVE" {
			// A fallback attempt must not be refused for the funds its own first attempt holds.
			ownHold, _ := microField(read.ownHold.Val(), 1)
			available += ownHold
		}
		wallet := *read.cached
		wallet.Balance = float64(balance) / microUnitsPerUnit
		availableBalance := float64(available) / microUnitsPerUnit
		wallet.AvailableBalance = &availableBalance
		live.wallets[wallet.ID] = &wallet
	}
	return live
}

func microField(fields []any, index int) (value int64, found bool) {
	if index >= len(fields) {
		return 0, false
	}
	text, ok := fields[index].(string)
	if !ok {
		return 0, false
	}
	value, err := strconv.ParseInt(text, 10, 64)
	return value, err == nil
}

// redisUnavailable reports whether Redis could not serve the command: no connection, a timeout, or a server
// that is starting, failing over or full. Any other error reply comes from a working server.
func redisUnavailable(err error) bool {
	var reply redis.Error
	if !errors.As(err, &reply) {
		return true
	}
	for _, prefix := range []string{"LOADING", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "TRYAGAIN", "OOM", "ERR max number of clients"} {
		if strings.HasPrefix(reply.Error(), prefix) {
			return true
		}
	}
	return false
}

// crc16XMODEM is the Redis Cluster CRC16, which MPilot uses to assign accounts to buckets.
func crc16XMODEM(value string) int {
	crc := 0
	for i := 0; i < len(value); i++ {
		crc ^= int(value[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = ((crc << 1) ^ 0x1021) & 0xffff
			} else {
				crc = (crc << 1) & 0xffff
			}
		}
	}
	return crc
}
