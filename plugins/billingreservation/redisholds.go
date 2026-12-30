package billingreservation

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/redis/go-redis/v9"
)

// walletOpsScript is a byte-for-byte copy of MPilot's
// backend/base/src/main/resources/lua/balance/wallet-ops.lua, the one Lua contract every writer of the
// live balances runs (TestWalletOpsScriptMatchesMPilot compares them when both repositories are checked out).
//
//go:embed wallet-ops.lua
var walletOpsScript string

const (
	// defaultBalanceKeyPrefix and defaultBalanceBucketCount are MPilot's own defaults.
	defaultBalanceKeyPrefix   = "mpilot:rcounter"
	defaultBalanceBucketCount = 48
	// holdIDGrace is how long Redis resolves a hold id after the hold's expiry (MPilot uses 2 days).
	holdIDGrace       = 48 * time.Hour
	microUnitsPerUnit = 1_000_000

	defaultBalancePublishTimeoutMS = 2000
	balancePublishAttempts         = 2
	redisReleaseAttempts           = 2
	giveUpAttempts                 = 4
	sharedHoldAttempts             = 3
	// walletMovePoll is how often a call retries while MPilot copies the wallet to another bucket.
	walletMovePoll = 20 * time.Millisecond

	maxBalanceBucketCount = 256
	holdBucketTagMask     = 0x4d36
)

// errRedisBalancesUnavailable means this call cannot run against Redis (the tenant is not seeded for
// the configured bucket count, the hold is not in Redis, or no balance publisher is wired). The caller
// falls back to MPilot's wallet-hold API, which works on Postgres only and never changes Redis.
var errRedisBalancesUnavailable = errors.New("live balances are not available in Redis for this call")

// errHoldNotInRedis is the errRedisBalancesUnavailable of a seeded tenant whose Redis has no such hold.
var errHoldNotInRedis = fmt.Errorf("hold not found: %w", errRedisBalancesUnavailable)

// BalanceRedisConfig points the plugin at the Redis that holds MPilot's live wallet balances
// (MPilot app.rating.redis-counter.*). When set, holds are reserved and released there directly
// instead of through the wallet-hold API.
type BalanceRedisConfig struct {
	Address  *schemas.EnvVar `json:"address"`
	Username *schemas.EnvVar `json:"username,omitempty"`
	Password *schemas.EnvVar `json:"password,omitempty"`
	Database int             `json:"database,omitempty"`
	TLS      bool            `json:"tls,omitempty"`
	// KeyPrefix must equal MPilot's app.rating.redis-counter.key-prefix (default "mpilot:rcounter").
	KeyPrefix string `json:"key_prefix,omitempty"`
	// PublishTimeoutMS bounds the Kafka send of a balance update (default 2000).
	PublishTimeoutMS int `json:"publish_timeout_ms,omitempty"`
	// Cluster connects with a Redis Cluster client; address is then a comma separated seed node list.
	Cluster bool `json:"cluster,omitempty"`
	// BucketCount must match MPilot's app.rating.redis-counter.bucket-count (1 = {tenant}, >1 = {tenant:b}).
	// Defaults to 48, like MPilot. On a mismatch the script reports the tenant as not seeded.
	BucketCount int `json:"bucket_count,omitempty"`
}

// BalanceEventPublisher sends balance updates to MPilot's per-tenant balance topic. The balance
// engine applies them to Postgres, so every change made in Redis must be published.
type BalanceEventPublisher interface {
	PublishBalance(ctx context.Context, tenantID, key string, payload []byte) error
}

// balanceUpdateMessage mirrors MPilot's BalanceUpdateMessage for a WALLET update.
type balanceUpdateMessage struct {
	Reason             string       `json:"reason"`
	Kind               string       `json:"kind"`
	TenantID           string       `json:"tenantId"`
	OccurredAtMillis   int64        `json:"occurredAtMillis"`
	WalletID           string       `json:"walletId"`
	BalanceDeltaMicro  int64        `json:"balanceDeltaMicro"`
	ReservedDeltaMicro int64        `json:"reservedDeltaMicro"`
	HoldChanges        []holdChange `json:"holdChanges"`
}

// holdChange mirrors MPilot's BalanceUpdateMessage.HoldChange.
type holdChange struct {
	Operation       string `json:"operation"`
	HoldID          string `json:"holdId"`
	AccountID       string `json:"accountId,omitempty"`
	RequestID       string `json:"requestId,omitempty"`
	AmountMicro     int64  `json:"amountMicro"`
	AllowOverage    bool   `json:"allowOverage"`
	ExpiresAtMillis *int64 `json:"expiresAtMillis,omitempty"`
}

// walletOpHold is the hold object wallet-ops.lua returns.
type walletOpHold struct {
	ID        string `json:"id"`
	WalletID  string `json:"w"`
	AccountID string `json:"a"`
	RequestID string `json:"r"`
	Amount    string `json:"m"`
	Status    string `json:"st"`
	ExpiresAt string `json:"exp"`
}

type walletOpResult struct {
	Err    string        `json:"err"`
	Hold   *walletOpHold `json:"h"`
	Replay int           `json:"rp"`
	Noop   int           `json:"noop"`
}

// holdError carries the HTTP status the wallet-hold API would have answered for the same failure.
type holdError struct {
	status  int
	message string
	// unreachable is true when Redis did not serve the call; the request then passes without a hold.
	unreachable bool
}

func (e *holdError) Error() string { return e.message }

type redisHoldStore struct {
	client       redis.UniversalClient
	script       *redis.Script
	budgetScript *redis.Script
	keyPrefix    string
	bucketCount  int
}

func newRedisHoldStore(config *BalanceRedisConfig) (*redisHoldStore, error) {
	address := envValue(config.Address)
	if address == "" {
		return nil, fmt.Errorf("balance_redis.address is required")
	}
	var tlsConfig *tls.Config
	if config.TLS {
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	var client redis.UniversalClient
	if config.Cluster {
		var addrs []string
		for _, part := range strings.Split(address, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				addrs = append(addrs, trimmed)
			}
		}
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:     addrs,
			Username:  envValue(config.Username),
			Password:  envValue(config.Password),
			TLSConfig: tlsConfig,
			// Without it a server that accepts connections but hangs ignores timeout_ms.
			ContextTimeoutEnabled: true,
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:                  address,
			Username:              envValue(config.Username),
			Password:              envValue(config.Password),
			DB:                    config.Database,
			TLSConfig:             tlsConfig,
			ContextTimeoutEnabled: true,
		})
	}
	keyPrefix := strings.TrimSpace(config.KeyPrefix)
	if keyPrefix == "" {
		keyPrefix = defaultBalanceKeyPrefix
	}
	bucketCount := config.BucketCount
	if bucketCount == 0 {
		bucketCount = defaultBalanceBucketCount
	} else if bucketCount < 0 {
		return nil, fmt.Errorf("balance_redis.bucket_count must not be negative, got %d", bucketCount)
	} else if bucketCount > maxBalanceBucketCount {
		return nil, fmt.Errorf("balance_redis.bucket_count must be <= %d, got %d", maxBalanceBucketCount, bucketCount)
	}
	return &redisHoldStore{
		client:       client,
		script:       redis.NewScript(walletOpsScript),
		budgetScript: redis.NewScript(budgetHoldsScript),
		keyPrefix:    keyPrefix,
		bucketCount:  bucketCount,
	}, nil
}

func envValue(value *schemas.EnvVar) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(value.GetValue())
}

func (s *redisHoldStore) close() error { return s.client.Close() }

// run executes one wallet-ops.lua operation against the resolved prefix for a tenant/bucket.
func (s *redisHoldStore) run(ctx context.Context, prefix, operation string, arguments map[string]any) (*walletOpResult, error) {
	scriptArguments, err := s.scriptArguments(prefix, operation, arguments)
	if err != nil {
		return nil, err
	}
	raw, err := s.script.Run(ctx, s.client, []string{prefix + "seeded"}, scriptArguments...).Text()
	if err != nil {
		return nil, balanceStoreError(err)
	}
	return decodeWalletOpResult(raw)
}

// runOnWallet is run for a wallet that may be moving to another bucket. The script changes nothing
// then, so the prefix is resolved again and the operation retried until ctx ends. retryElsewhere looks
// at any other failure and says whether the wallet or hold has only just left (or not yet reached) prefix.
func (s *redisHoldStore) runOnWallet(
	ctx context.Context, resolvePrefix func() (string, error), operation string, arguments map[string]any,
	retryElsewhere func(prefix, failure string) (bool, error),
) (*walletOpResult, error) {
	for waited := false; ; waited = true {
		prefix, err := resolvePrefix()
		if err != nil {
			return nil, err
		}
		result, err := s.run(ctx, prefix, operation, arguments)
		if err != nil && waited && ctx.Err() != nil {
			return nil, errWalletStillMoving // the wait used up the time, Redis itself answers
		}
		if err != nil || result.Err == "" {
			return result, err
		}
		if result.Err != walletMoving {
			retry, err := retryElsewhere(prefix, result.Err)
			if err != nil || !retry {
				return result, err
			}
		}
		if err := waitForWalletMove(ctx); err != nil {
			return nil, err
		}
	}
}

// walletMoving is the script's answer while the wallet is being copied to another bucket.
const walletMoving = "WALLET_MOVING"

var errWalletStillMoving = &holdError{status: http.StatusServiceUnavailable, message: "the wallet is moving to another Redis bucket"}

func waitForWalletMove(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return errWalletStillMoving
	case <-time.After(walletMovePoll):
		return nil
	}
}

// walletArriving reports whether a wallet missing from bucket is still on its way there, or arrived
// after the script ran. MPilot's RedisWalletOperations.destinationMoveState makes the same check.
func (s *redisHoldStore) walletArriving(ctx context.Context, tenantID string, funding TenantFunding, bucket int) (bool, error) {
	if s.bucketCount <= 1 {
		return false, nil
	}
	directoryBucket, err := s.client.HGet(ctx, s.bucketPrefix(tenantID, -1)+"wb", funding.WalletID).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, balanceStoreError(err)
	}
	if directoryBucket != strconv.Itoa(bucket) {
		moving, err := s.client.Exists(ctx,
			s.keyPrefix+":{"+tenantID+":"+directoryBucket+"}:wm:"+funding.WalletID).Result()
		if err != nil {
			return false, balanceStoreError(err)
		}
		return moving > 0, nil
	}
	fields, err := s.client.HMGet(ctx, s.bucketPrefix(tenantID, bucket)+"w:"+funding.WalletID, "bal", "acct", "elig").Result()
	if err != nil {
		return false, balanceStoreError(err)
	}
	return fields[0] != nil && fields[1] == funding.AccountID && fields[2] == "1", nil
}

func (s *redisHoldStore) scriptArguments(prefix, operation string, arguments map[string]any) ([]any, error) {
	argumentsJSON, err := json.Marshal(arguments)
	if err != nil {
		return nil, &holdError{status: http.StatusInternalServerError, message: "encode wallet operation: " + err.Error()}
	}
	return []any{prefix, time.Now().UnixMilli(), operation, string(argumentsJSON),
		int64(holdIDGrace.Seconds()), strconv.Itoa(s.bucketCount)}, nil
}

func balanceStoreError(err error) error {
	return &holdError{status: http.StatusServiceUnavailable, message: "live balance store: " + err.Error(),
		unreachable: redisUnavailable(err)}
}

func decodeWalletOpResult(raw string) (*walletOpResult, error) {
	var result walletOpResult
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return nil, &holdError{status: http.StatusServiceUnavailable, message: "live balance store returned an unreadable result"}
	}
	return &result, nil
}

func (s *redisHoldStore) bucketPrefix(tenantID string, bucket int) string {
	if bucket < 0 {
		return s.keyPrefix + ":{" + tenantID + "}:"
	}
	return fmt.Sprintf("%s:{%s:%d}:", s.keyPrefix, tenantID, bucket)
}

func (s *redisHoldStore) resolveHoldPrefix(ctx context.Context, tenantID, holdID string) (string, bool, error) {
	if s.bucketCount <= 1 {
		return s.bucketPrefix(tenantID, -1), true, nil
	}
	// The directory wins over the bucket in the hold id: a hold that moved together with its wallet
	// still names the bucket it left.
	directoryBucket, err := s.client.HGet(ctx, s.bucketPrefix(tenantID, -1)+"hb", holdID).Result()
	if err == nil {
		return s.keyPrefix + ":{" + tenantID + ":" + directoryBucket + "}:", true, nil
	}
	if !errors.Is(err, redis.Nil) {
		return "", false, balanceStoreError(err)
	}
	if bucket := extractHoldBucket(holdID, s.bucketCount); bucket >= 0 {
		return s.bucketPrefix(tenantID, bucket), true, nil
	}
	return "", false, nil
}

// reserve creates an ACTIVE hold, or returns the identical one that already exists for the request.
func (s *redisHoldStore) reserve(
	ctx context.Context, tenantID string, funding TenantFunding, requestID string, amountMicro int64, allowOverage bool, ttl time.Duration,
) (hold *walletOpHold, replay bool, err error) {
	bucket := accountBucket(funding.AccountID, s.bucketCount)
	prefix := s.bucketPrefix(tenantID, bucket)
	newID := newHoldID(bucket)
	overage := 0
	if allowOverage {
		overage = 1
	}
	result, err := s.runOnWallet(ctx, func() (string, error) { return prefix, nil }, "RESERVE", map[string]any{
		"w":   funding.WalletID,
		"a":   funding.AccountID,
		"r":   requestID,
		"m":   fmt.Sprintf("%d", amountMicro),
		"ov":  overage,
		"exp": time.Now().Add(ttl).UnixMilli(),
		"id":  newID,
	}, func(_, failure string) (bool, error) {
		if failure != "WALLET_NOT_FOUND" {
			return false, nil
		}
		return s.walletArriving(ctx, tenantID, funding, bucket)
	})
	if err != nil {
		return nil, false, err
	}
	switch result.Err {
	case "":
		if result.Hold == nil {
			return nil, false, &holdError{status: http.StatusServiceUnavailable, message: "live balance store returned no hold"}
		}
		// The client resends the script when a reply is lost. The hold is then this call's own, not a replay.
		return result.Hold, result.Replay == 1 && result.Hold.ID != newID, nil
	case "NOT_SEEDED":
		return nil, false, errRedisBalancesUnavailable
	case "WALLET_NOT_FOUND":
		return nil, false, &holdError{status: http.StatusNotFound,
			message: "No active, approved prepaid wallet " + funding.WalletID + " for account " + funding.AccountID}
	case "INSUFFICIENT":
		return nil, false, &holdError{status: http.StatusConflict,
			message: "Insufficient available balance on wallet " + funding.WalletID}
	default:
		return nil, false, &holdError{status: http.StatusConflict,
			message: "A different hold already exists for request " + requestID + " on wallet " + funding.WalletID}
	}
}

// creatorLeft is the member of a hold's user set that says its creator gave the hold up.
const creatorLeft = "creator-left"

// holdUse is one request's use of a hold. userToken is empty for the request that created the hold.
type holdUse struct {
	hold      *walletOpHold
	userToken string
}

// holdUsersKey is the set of replayed requests that use a hold besides its creator, in the slot of the
// hold. It holds one token per request and not a count, because the Redis client resends a command whose
// reply was lost: adding or removing a token twice changes nothing.
func holdUsersKey(prefix, holdID string) string { return prefix + "hu:" + holdID }

// reserveOrShare is reserve for callers that give the hold up when publishing it fails. A replayed hold
// gets this request's token, which stops the others from releasing it (see giveUp), and is then read
// again, because its last user may have released it just before the token was written. When an error is
// returned together with a use, the token may be written and the caller must give that use up.
func (s *redisHoldStore) reserveOrShare(
	ctx context.Context, tenantID string, funding TenantFunding, requestID string, amountMicro int64, allowOverage bool, ttl time.Duration,
) (*holdUse, error) {
	prefix := s.bucketPrefix(tenantID, accountBucket(funding.AccountID, s.bucketCount))
	var joined *holdUse
	for attempt := 0; attempt < sharedHoldAttempts; attempt++ {
		hold, replay, err := s.reserve(ctx, tenantID, funding, requestID, amountMicro, allowOverage, ttl)
		if err != nil {
			return joined, err
		}
		if !replay {
			return &holdUse{hold: hold}, nil
		}
		if joined != nil && hold.ID == joined.hold.ID {
			return &holdUse{hold: hold, userToken: joined.userToken}, nil
		}
		// A hold joined earlier in this loop is gone, so its token needs no removal.
		joined = &holdUse{hold: hold, userToken: newHoldID(-1)}
		usersKey := holdUsersKey(prefix, hold.ID)
		if _, err := s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.SAdd(ctx, usersKey, joined.userToken)
			pipe.Expire(ctx, usersKey, ttl)
			return nil
		}); err != nil {
			return joined, balanceStoreError(err)
		}
	}
	return joined, &holdError{status: http.StatusServiceUnavailable,
		message: "the hold of request " + requestID + " keeps changing"}
}

// giveUp ends one request's use of a hold whose balance update it could not publish. The last user
// releases the hold; until then only the set of users changes. WATCH makes the check and the change one
// step, so it is repeated when another request joined or left in between, until ctx ends. Giving the same
// use up twice is safe, so a Redis failure is tried again too: outside a cluster the client does not
// retry a WATCH transaction itself.
func (s *redisHoldStore) giveUp(ctx context.Context, tenantID, accountID string, use *holdUse) error {
	holdID := use.hold.ID
	prefix := s.bucketPrefix(tenantID, accountBucket(accountID, s.bucketCount))
	usersKey := holdUsersKey(prefix, holdID)
	scriptArguments, err := s.scriptArguments(prefix, "RELEASE", map[string]any{"id": holdID, "why": "RELEASE"})
	if err != nil {
		return err
	}
	failures := 0
	for {
		var releaseCommand *redis.Cmd
		err := s.client.Watch(ctx, func(tx *redis.Tx) error {
			releaseCommand = nil
			members, err := tx.SMembers(ctx, usersKey).Result()
			if err != nil {
				return err
			}
			isCreator := use.userToken == ""
			usedByOthers := !isCreator && !slices.Contains(members, creatorLeft)
			for _, member := range members {
				if member != creatorLeft && member != use.userToken {
					usedByOthers = true
				}
			}
			_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				switch {
				case usedByOthers && isCreator:
					pipe.SAdd(ctx, usersKey, creatorLeft)
				case usedByOthers:
					pipe.SRem(ctx, usersKey, use.userToken)
				default:
					releaseCommand = s.script.Eval(ctx, pipe, []string{prefix + "seeded"}, scriptArguments...)
				}
				return nil
			})
			return err
		}, usersKey)
		if errors.Is(err, redis.TxFailedErr) {
			continue
		}
		if err != nil {
			failures++
			if failures < giveUpAttempts && ctx.Err() == nil {
				continue
			}
			return balanceStoreError(err)
		}
		if releaseCommand == nil {
			return nil
		}
		raw, err := releaseCommand.Text()
		if err != nil {
			return balanceStoreError(err)
		}
		result, err := decodeWalletOpResult(raw)
		if err != nil {
			return err
		}
		switch result.Err {
		case "":
			return nil
		case walletMoving:
			if err := waitForWalletMove(ctx); err != nil {
				return err
			}
		case "HOLD_NOT_FOUND":
			// The hold may have moved to another bucket together with its wallet.
			movedPrefix, found, err := s.resolveHoldPrefix(ctx, tenantID, holdID)
			if err != nil || !found || movedPrefix == prefix {
				return err
			}
			if _, err := s.release(ctx, tenantID, holdID); err != nil && !errors.Is(err, errHoldNotInRedis) {
				return err
			}
			return nil
		default:
			return fmt.Errorf("wallet hold release failed: %s", result.Err)
		}
	}
}

// wasCaptured reports whether rating captured the hold. MPilot leaves a marker for the request then.
func (s *redisHoldStore) wasCaptured(ctx context.Context, tenantID string, hold *walletOpHold) (bool, error) {
	prefix, found, err := s.resolveHoldPrefix(ctx, tenantID, hold.ID)
	if err != nil || !found {
		return false, err
	}
	markers, err := s.client.Exists(ctx, prefix+"hc:"+hold.WalletID+":"+hold.RequestID).Result()
	if err != nil {
		return false, balanceStoreError(err)
	}
	return markers > 0, nil
}

// find reads the wallet and amount of a hold, or returns nil when Redis has no such hold.
func (s *redisHoldStore) find(ctx context.Context, tenantID, holdID string) (*walletOpHold, error) {
	prefix, found, err := s.resolveHoldPrefix(ctx, tenantID, holdID)
	if err != nil || !found {
		return nil, err
	}
	reference, err := s.client.Get(ctx, prefix+"hid:"+holdID).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, balanceStoreError(err)
	}
	amount, err := s.client.HGet(ctx, prefix+"h:"+reference, "amt").Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, balanceStoreError(err)
	}
	walletID, requestID, _ := strings.Cut(reference, ":")
	return &walletOpHold{ID: holdID, WalletID: walletID, RequestID: requestID, Amount: amount}, nil
}

// release frees the reservation of an ACTIVE hold. It returns a nil hold when the hold was no
// longer ACTIVE (already released, expired or captured), so nothing changed.
func (s *redisHoldStore) release(ctx context.Context, tenantID, holdID string) (*walletOpHold, error) {
	resolvePrefix := func() (string, error) {
		prefix, found, err := s.resolveHoldPrefix(ctx, tenantID, holdID)
		if err == nil && !found {
			err = errRedisBalancesUnavailable
		}
		return prefix, err
	}
	result, err := s.runOnWallet(ctx, resolvePrefix, "RELEASE", map[string]any{"id": holdID, "why": "RELEASE"},
		func(prefix, failure string) (bool, error) {
			if failure != "HOLD_NOT_FOUND" {
				return false, nil
			}
			currentPrefix, err := resolvePrefix()
			return currentPrefix != prefix, err
		})
	if err != nil {
		return nil, err
	}
	switch result.Err {
	case "":
		if result.Noop == 1 || result.Hold == nil {
			return nil, nil
		}
		return result.Hold, nil
	case "NOT_SEEDED":
		return nil, errRedisBalancesUnavailable
	case "HOLD_NOT_FOUND":
		return nil, errHoldNotInRedis
	default:
		return nil, &holdError{status: http.StatusConflict, message: "wallet hold release failed: " + result.Err}
	}
}

// amountToMicro converts a decimal currency amount to micro-units, rounding half up like MPilot.
func amountToMicro(amount string) (int64, error) {
	value, ok := new(big.Rat).SetString(strings.TrimSpace(amount))
	if !ok || value.Sign() <= 0 {
		return 0, fmt.Errorf("hold amount %q must be a positive decimal", amount)
	}
	value.Mul(value, big.NewRat(microUnitsPerUnit, 1))
	twiceNumerator := new(big.Int).Mul(value.Num(), big.NewInt(2))
	twiceNumerator.Add(twiceNumerator, value.Denom())
	rounded := twiceNumerator.Quo(twiceNumerator, new(big.Int).Mul(value.Denom(), big.NewInt(2)))
	if !rounded.IsInt64() || rounded.Sign() <= 0 {
		return 0, fmt.Errorf("hold amount %q is out of range", amount)
	}
	return rounded.Int64(), nil
}

// newHoldID returns a valid RFC 4122 version 4 UUID. When bucket >= 0, the bucket index and a
// 16-bit CRC16 tag are encoded in the trailing hex digits identically to MPilot's BalanceRedisKeys.newHoldId.
func newHoldID(bucket int) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic("billing reservation: cannot read random bytes: " + err.Error())
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	base := fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
	if bucket < 0 {
		return base
	}
	prefix28 := base[:28]
	bucketHex := fmt.Sprintf("%02x", bucket&0xff)
	tail2 := base[34:36]
	tag := (crc16XMODEM(prefix28+bucketHex+tail2) ^ holdBucketTagMask) & 0xffff
	return fmt.Sprintf("%s%04x%s%s", prefix28, tag, bucketHex, tail2)
}

func extractHoldBucket(holdID string, bucketCount int) int {
	canonical := strings.ToLower(strings.TrimSpace(holdID))
	if bucketCount <= 1 || len(canonical) != 36 {
		return -1
	}
	actualTag, err := strconv.ParseUint(canonical[28:32], 16, 16)
	if err != nil {
		return -1
	}
	bucketVal, err := strconv.ParseUint(canonical[32:34], 16, 8)
	if err != nil {
		return -1
	}
	expectedTag := (crc16XMODEM(canonical[:28]+canonical[32:36]) ^ holdBucketTagMask) & 0xffff
	if int(actualTag) != expectedTag || int(bucketVal) >= bucketCount {
		return -1
	}
	return int(bucketVal)
}

func accountBucket(accountID string, bucketCount int) int {
	if bucketCount <= 1 {
		return -1
	}
	return crc16XMODEM(accountID) % bucketCount
}

// crc16XMODEM computes the Redis Cluster CRC16 (poly 0x1021, init 0x0000), matching BalanceRedisKeys.crc16.
func crc16XMODEM(value string) int {
	crc := 0
	for i := 0; i < len(value); i++ {
		crc ^= int(value[i]) << 8
		for bit := 0; bit < 8; bit++ {
			if (crc & 0x8000) != 0 {
				crc = ((crc << 1) ^ 0x1021) & 0xffff
			} else {
				crc = (crc << 1) & 0xffff
			}
		}
	}
	return crc
}

// SetBalanceEventPublisher wires the Kafka publisher used for balance updates. Without it holds
// keep going through the wallet-hold API.
func (p *Plugin) SetBalanceEventPublisher(publisher BalanceEventPublisher) {
	p.publisherMu.Lock()
	defer p.publisherMu.Unlock()
	p.balancePublisher = publisher
}

func (p *Plugin) currentBalancePublisher() BalanceEventPublisher {
	p.publisherMu.RLock()
	defer p.publisherMu.RUnlock()
	return p.balancePublisher
}

// reserveInRedis reserves the hold in Redis and publishes the balance update that makes Postgres
// follow. It returns errRedisBalancesUnavailable when the HTTP API must serve the call instead.
func (p *Plugin) reserveInRedis(ctx context.Context, tenantID string, payload reserveRequest) (string, int, error) {
	publisher := p.currentBalancePublisher()
	if p.redisHolds == nil || publisher == nil {
		return "", 0, errRedisBalancesUnavailable
	}
	amountMicro, err := amountToMicro(payload.Amount)
	if err != nil {
		return "", http.StatusBadRequest, err
	}
	// Cancelling halfway could leave a hold in Redis that no caller knows about.
	redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
	use, err := p.redisHolds.reserveOrShare(redisCtx, tenantID,
		TenantFunding{AccountID: payload.AccountID, WalletID: payload.WalletID},
		payload.RequestID, amountMicro, payload.AllowOverage, time.Duration(payload.TTLSeconds)*time.Second)
	cancel()
	if err != nil {
		if use != nil {
			p.giveUpHold(ctx, tenantID, payload.AccountID, use)
		}
		return "", holdErrorStatus(err), err
	}
	hold := use.hold
	if use.userToken != "" {
		return p.republishHold(ctx, publisher, tenantID, payload, use, amountMicro)
	}
	expiresAtMillis := time.Now().Add(time.Duration(payload.TTLSeconds) * time.Second).UnixMilli()
	create := balanceUpdateMessage{
		Reason: "HOLD_RESERVE", Kind: "WALLET", TenantID: tenantID,
		OccurredAtMillis: time.Now().UnixMilli(), WalletID: payload.WalletID,
		ReservedDeltaMicro: amountMicro,
		HoldChanges: []holdChange{{
			Operation: "CREATE", HoldID: hold.ID, AccountID: payload.AccountID,
			RequestID: payload.RequestID, AmountMicro: amountMicro, AllowOverage: payload.AllowOverage,
			ExpiresAtMillis: &expiresAtMillis,
		}},
	}
	if err := p.publishBalanceUpdate(ctx, publisher, tenantID, create); err != nil {
		p.giveUpHold(ctx, tenantID, payload.AccountID, use)
		return "", http.StatusServiceUnavailable, fmt.Errorf("publish balance update: %w", err)
	}
	return hold.ID, http.StatusCreated, nil
}

// giveUpHold takes a hold that this request could not confirm or publish back out of Redis, unless
// another request with the same id uses it. No balance event is sent, because this request never told
// Postgres of the hold.
func (p *Plugin) giveUpHold(ctx context.Context, tenantID, accountID string, use *holdUse) {
	redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
	defer cancel()
	if err := p.redisHolds.giveUp(redisCtx, tenantID, accountID, use); err != nil {
		p.logger.Error("billing reservation: request could not use hold %s and could not give it up "+
			"in Redis (it expires at its TTL): %v", use.hold.ID, err)
	}
}

// republishHold sends the CREATE of a hold that already existed, because the call that created it may
// have stopped before publishing. MPilot ignores a CREATE for a hold it already has. The reserved delta
// is zero because this call reserved nothing; MPilot does not apply that field, it copies the reserved
// balance from Redis. When publishing fails the hold is released only if
// no other request uses it.
func (p *Plugin) republishHold(
	ctx context.Context, publisher BalanceEventPublisher, tenantID string, payload reserveRequest,
	use *holdUse, amountMicro int64,
) (string, int, error) {
	hold := use.hold
	expiresAtMillis, err := strconv.ParseInt(hold.ExpiresAt, 10, 64)
	if err != nil {
		p.giveUpHold(ctx, tenantID, payload.AccountID, use)
		return "", http.StatusServiceUnavailable, fmt.Errorf("hold %s has an unreadable expiry %q: %w", hold.ID, hold.ExpiresAt, err)
	}
	create := balanceUpdateMessage{
		Reason: "HOLD_RESERVE", Kind: "WALLET", TenantID: tenantID,
		OccurredAtMillis: time.Now().UnixMilli(), WalletID: payload.WalletID,
		HoldChanges: []holdChange{{
			Operation: "CREATE", HoldID: hold.ID, AccountID: payload.AccountID,
			RequestID: payload.RequestID, AmountMicro: amountMicro, AllowOverage: payload.AllowOverage,
			ExpiresAtMillis: &expiresAtMillis,
		}},
	}
	if err := p.publishBalanceUpdate(ctx, publisher, tenantID, create); err != nil {
		p.giveUpHold(ctx, tenantID, payload.AccountID, use)
		return "", http.StatusServiceUnavailable, fmt.Errorf("publish balance update: %w", err)
	}
	return hold.ID, http.StatusOK, nil
}

// releaseHoldWithRetry releases the hold even when the request was cancelled, and tries again when Redis
// fails: the wallet-hold API cannot free a hold that is in Redis. The hold is read first, because a
// release whose reply was lost makes the next one answer "not found", also inside the Redis client, which
// resends commands itself. A hold that was there and is now gone counts as released, so that the caller
// still publishes the release, unless rating captured it. If it expired or another call released it,
// that writer publishes too, and MPilot changes a hold only while it is ACTIVE.
func (p *Plugin) releaseHoldWithRetry(ctx context.Context, tenantID, holdID string) (*walletOpHold, error) {
	var knownHold, releasedHold *walletOpHold
	var err error
	for attempt := 0; attempt < redisReleaseAttempts; attempt++ {
		knownHold, releasedHold, err = p.findAndRelease(ctx, tenantID, holdID, knownHold)
		if err == nil || holdErrorStatus(err) != http.StatusServiceUnavailable || errors.Is(err, errRedisBalancesUnavailable) {
			break
		}
	}
	return releasedHold, err
}

// findAndRelease is one attempt of releaseHoldWithRetry. It returns the hold as read before the release.
func (p *Plugin) findAndRelease(
	ctx context.Context, tenantID, holdID string, knownHold *walletOpHold,
) (*walletOpHold, *walletOpHold, error) {
	redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
	defer cancel()
	if knownHold == nil {
		var err error
		if knownHold, err = p.redisHolds.find(redisCtx, tenantID, holdID); err != nil {
			return nil, nil, err
		}
	}
	releasedHold, err := p.redisHolds.release(redisCtx, tenantID, holdID)
	if knownHold == nil || !errors.Is(err, errHoldNotInRedis) {
		return knownHold, releasedHold, err
	}
	captured, err := p.redisHolds.wasCaptured(redisCtx, tenantID, knownHold)
	if err != nil || captured {
		return knownHold, nil, err
	}
	return knownHold, knownHold, nil
}

// releaseInRedis releases the hold in Redis and publishes the balance update. It returns
// errRedisBalancesUnavailable when the hold is not in Redis, so the HTTP API can release it.
func (p *Plugin) releaseInRedis(ctx context.Context, tenantID, holdID string) (int, error) {
	publisher := p.currentBalancePublisher()
	if p.redisHolds == nil || publisher == nil {
		return 0, errRedisBalancesUnavailable
	}
	hold, err := p.releaseHoldWithRetry(ctx, tenantID, holdID)
	if err != nil {
		return holdErrorStatus(err), err
	}
	if hold == nil {
		return http.StatusOK, nil
	}
	amountMicro, err := strconv.ParseInt(hold.Amount, 10, 64)
	if err != nil {
		p.logger.Error("billing reservation: released hold %s with unreadable amount %q: %v", holdID, hold.Amount, err)
		return http.StatusOK, nil
	}
	release := balanceUpdateMessage{
		Reason: "HOLD_RELEASE", Kind: "WALLET", TenantID: tenantID,
		OccurredAtMillis: time.Now().UnixMilli(), WalletID: hold.WalletID,
		ReservedDeltaMicro: -amountMicro,
		HoldChanges:        []holdChange{{Operation: "RELEASE", HoldID: holdID}},
	}
	if err := p.publishBalanceUpdate(ctx, publisher, tenantID, release); err != nil {
		// The funds are free in Redis, which enforces balances; Postgres keeps the reservation until
		// reconciliation reports the reserved-balance drift.
		p.logger.Error("billing reservation: hold %s was released in Redis but its balance update failed: %v", holdID, err)
	}
	return http.StatusOK, nil
}

func (p *Plugin) publishBalanceUpdate(ctx context.Context, publisher BalanceEventPublisher, tenantID string, message balanceUpdateMessage) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	timeout := time.Duration(defaultBalancePublishTimeoutMS) * time.Millisecond
	if p.config.BalanceRedis != nil && p.config.BalanceRedis.PublishTimeoutMS > 0 {
		timeout = time.Duration(p.config.BalanceRedis.PublishTimeoutMS) * time.Millisecond
	}
	var lastErr error
	for attempt := 0; attempt < balancePublishAttempts; attempt++ {
		publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		lastErr = publisher.PublishBalance(publishCtx, tenantID, message.WalletID, payload)
		cancel()
		if lastErr == nil {
			return nil
		}
	}
	return lastErr
}

func holdErrorStatus(err error) int {
	var failure *holdError
	if errors.As(err, &failure) {
		return failure.status
	}
	return http.StatusServiceUnavailable
}
