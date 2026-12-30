package billingreservation

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/redis/go-redis/v9"
)

// budgetHoldsScript is a byte-for-byte copy of MPilot's
// backend/base/src/main/resources/lua/balance/budget-holds.lua (TestBudgetHoldsScriptMatchesMPilot).
//
//go:embed budget-holds.lua
var budgetHoldsScript string

const budgetHoldContextKey schemas.BifrostContextKey = "mpilot-budget-hold"

// BudgetHoldResolver is implemented by a FundingResolver that knows the budgets of a request and can record
// that a request passed unchecked.
type BudgetHoldResolver interface {
	// ResolveBudgetHolds returns the billing account of the current attempt and the hard-limited budgets to hold
	// its estimated cost on, keyed by the account that owns them.
	ResolveBudgetHolds(ctx context.Context) (billingAccountID string, budgetsByAccount map[string][]string)
	// MarkBalanceUnchecked records that the request passes although Redis could not confirm its funds.
	MarkBalanceUnchecked(ctx *schemas.BifrostContext, reason string)
}

// budgetHold is the hold of a request on its budgets. Rating drops it when it adds the real cost.
type budgetHold struct {
	tenantID    string
	requestID   string
	amountMicro int64
	// buckets maps each Redis bucket to the budget ids held there. The billing account's bucket is always
	// present, because rating looks for the hold there first. The key is -1 for an unbucketed tenant.
	buckets map[int][]string
	// outputDelivered has the meaning of reservation.OutputDelivered.
	outputDelivered bool
}

type budgetExceededError struct{ budgetID string }

func (e *budgetExceededError) Error() string {
	return "budget exceeded: the estimated cost does not fit the remaining budget " + e.budgetID
}

type budgetHoldResult struct {
	Err    string `json:"err"`
	Budget string `json:"b"`
}

func (p *Plugin) budgetHoldResolver() BudgetHoldResolver {
	p.publisherMu.RLock()
	defer p.publisherMu.RUnlock()
	resolver, _ := p.fundingResolver.(BudgetHoldResolver)
	return resolver
}

// budgetBuckets returns the buckets to hold in for the current attempt, or nil when no hard-limited budget
// applies or holds cannot be placed in Redis.
func (p *Plugin) budgetBuckets(ctx context.Context) map[int][]string {
	resolver := p.budgetHoldResolver()
	if p.redisHolds == nil || resolver == nil {
		return nil
	}
	billingAccountID, budgetsByAccount := resolver.ResolveBudgetHolds(ctx)
	if billingAccountID == "" || len(budgetsByAccount) == 0 {
		return nil
	}
	buckets := map[int][]string{accountBucket(billingAccountID, p.redisHolds.bucketCount): {}}
	for accountID, budgetIDs := range budgetsByAccount {
		bucket := accountBucket(accountID, p.redisHolds.bucketCount)
		buckets[bucket] = append(buckets[bucket], budgetIDs...)
	}
	for _, budgetIDs := range buckets {
		slices.Sort(budgetIDs)
	}
	return buckets
}

// holdBudgets holds the estimated cost on the budgets of this attempt. A fallback attempt keeps the hold of the
// attempt before it when that one covers it, and replaces it otherwise.
func (p *Plugin) holdBudgets(ctx *schemas.BifrostContext, tenantID, requestID, amount string, buckets map[int][]string) error {
	existing, _ := ctx.Value(budgetHoldContextKey).(*budgetHold)
	if len(buckets) == 0 {
		if existing != nil {
			p.releaseBudgets(ctx, existing)
		}
		return nil
	}
	amountMicro, err := amountToMicro(amount)
	if err != nil {
		// Nothing to hold, for example a free model. The wallet hold decides what that means for a prepaid account.
		p.logger.Debug("no budget hold: %v", err)
		return nil
	}
	if existing != nil {
		sameBudgets := maps.EqualFunc(existing.buckets, buckets, slices.Equal)
		if sameBudgets && amountMicro <= existing.amountMicro {
			return nil
		}
		if !sameBudgets {
			p.releaseBudgets(ctx, existing)
		}
	}
	hold := &budgetHold{tenantID: tenantID, requestID: requestID, amountMicro: amountMicro, buckets: buckets}
	// Set before the call: when a reply is lost, the hold may exist and a failed request must release it.
	ctx.SetValue(budgetHoldContextKey, hold)
	redisCtx, cancel := p.redisContext(ctx)
	defer cancel()
	err = p.redisHolds.reserveBudgets(redisCtx, hold, time.Duration(p.config.HoldTTLSeconds)*time.Second)
	if err != nil && !isRedisUnreachable(err) {
		p.releaseBudgets(ctx, hold)
	}
	return err
}

// releaseBudgets drops the hold of a request that will not be billed. A hold that cannot be released expires.
func (p *Plugin) releaseBudgets(ctx *schemas.BifrostContext, hold *budgetHold) {
	ctx.SetValue(budgetHoldContextKey, nil)
	redisCtx, cancel := p.redisContext(ctx)
	defer cancel()
	if err := p.redisHolds.releaseBudgets(redisCtx, hold); err != nil {
		p.logger.Warn("budget hold of request %s was not released and stays until it expires: %v", hold.requestID, err)
	}
}

// redisContext outlives a cancelled request, so that no call stops halfway through its buckets.
func (p *Plugin) redisContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
}

// passUnchecked lets a request through because Redis is unreachable, whatever fail_closed says. Governance
// stores the request, and its usage is published and rated as usual.
func (p *Plugin) passUnchecked(ctx *schemas.BifrostContext, cause error) {
	p.logger.Warn("request passes without a budget or wallet hold: %v", cause)
	if resolver := p.budgetHoldResolver(); resolver != nil {
		resolver.MarkBalanceUnchecked(ctx, cause.Error())
	}
}

func budgetHoldRejection(err error) *schemas.LLMPluginShortCircuit {
	var exceeded *budgetExceededError
	if errors.As(err, &exceeded) {
		rejection := reservationErrorAllowFallbacks(http.StatusPaymentRequired, err.Error())
		rejection.Type = bifrost.Ptr("budget_exceeded")
		return &schemas.LLMPluginShortCircuit{Error: rejection}
	}
	return &schemas.LLMPluginShortCircuit{Error: reservationErrorAllowFallbacks(holdErrorStatus(err), err.Error())}
}

// reserveBudgets holds the amount bucket by bucket. After an error some buckets may hold; the caller releases them.
func (s *redisHoldStore) reserveBudgets(ctx context.Context, hold *budgetHold, ttl time.Duration) error {
	expiresAt := time.Now().Add(ttl).UnixMilli()
	for _, bucket := range slices.Sorted(maps.Keys(hold.buckets)) {
		otherBuckets := ""
		for _, other := range slices.Sorted(maps.Keys(hold.buckets)) {
			if other == bucket {
				continue
			}
			if otherBuckets != "" {
				otherBuckets += ","
			}
			otherBuckets += strconv.Itoa(other)
		}
		result, err := s.runBudgetHolds(ctx, hold.tenantID, bucket, "RESERVE", map[string]any{
			"r": hold.requestID, "m": strconv.FormatInt(hold.amountMicro, 10), "exp": expiresAt,
			"b": hold.buckets[bucket], "o": otherBuckets,
		})
		if err != nil {
			return err
		}
		switch result.Err {
		case "":
		case "EXCEEDED":
			return &budgetExceededError{budgetID: result.Budget}
		case "NOT_SEEDED":
			return errRedisBalancesUnavailable
		default:
			return &holdError{status: http.StatusServiceUnavailable, message: "budget hold failed: " + result.Err}
		}
	}
	return nil
}

func (s *redisHoldStore) releaseBudgets(ctx context.Context, hold *budgetHold) error {
	var failures []error
	for bucket := range hold.buckets {
		_, err := s.runBudgetHolds(ctx, hold.tenantID, bucket, "RELEASE", map[string]any{"rs": []string{hold.requestID}})
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

func (s *redisHoldStore) runBudgetHolds(ctx context.Context, tenantID string, bucket int, operation string, arguments map[string]any) (*budgetHoldResult, error) {
	argumentsJSON, err := json.Marshal(arguments)
	if err != nil {
		return nil, fmt.Errorf("encode budget hold operation: %w", err)
	}
	prefix := s.bucketPrefix(tenantID, bucket)
	raw, err := s.budgetScript.Run(ctx, s.client, []string{prefix + "seeded"},
		prefix, time.Now().UnixMilli(), operation, string(argumentsJSON), strconv.Itoa(s.bucketCount)).Text()
	if err != nil {
		return nil, balanceStoreError(err)
	}
	var result budgetHoldResult
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return nil, &holdError{status: http.StatusServiceUnavailable, message: "live balance store returned an unreadable result"}
	}
	return &result, nil
}

func isRedisUnreachable(err error) bool {
	var failure *holdError
	return errors.As(err, &failure) && failure.unreachable
}

// redisUnavailable reports whether Redis could not serve the command: no connection, a timeout, or a server
// that is starting, failing over or full. Any other error reply comes from a working server. The governance
// plugin has the same rule for its reads.
func redisUnavailable(err error) bool {
	var reply redis.Error
	if !errors.As(err, &reply) {
		return true
	}
	for _, prefix := range []string{"LOADING", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "TRYAGAIN", "OOM", "ERR max number of clients"} {
		if redis.HasErrorPrefix(reply, prefix) {
			return true
		}
	}
	return false
}
