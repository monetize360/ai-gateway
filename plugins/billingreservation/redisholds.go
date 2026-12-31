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

	redisReleaseAttempts = 2
	// walletMovePoll is how often a call retries while MPilot copies the wallet to another bucket.
	walletMovePoll = 20 * time.Millisecond

	maxBalanceBucketCount = 256
	holdBucketTagMask     = 0x4d36
)

// errRedisBalancesUnavailable means this call cannot run against Redis (the tenant is not seeded for
// the configured bucket count, or the hold id names no bucket). The caller falls back to MPilot's wallet-hold API, which seeds the tenant when needed
// and places the hold in the same Redis.
var errRedisBalancesUnavailable = errors.New("live balances are not available in Redis for this call")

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
	// Cluster connects with a Redis Cluster client; address is then a comma separated seed node list.
	Cluster bool `json:"cluster,omitempty"`
	// BucketCount must match MPilot's app.rating.redis-counter.bucket-count (1 = {tenant}, >1 = {tenant:b}).
	// Defaults to 48, like MPilot. On a mismatch the script reports the tenant as not seeded.
	BucketCount int `json:"bucket_count,omitempty"`
}

// walletOpHold is the part of the hold wallet-ops.lua returns that the gateway needs.
type walletOpHold struct {
	ID string `json:"id"`
}

type walletOpResult struct {
	Err    string        `json:"err"`
	Hold   *walletOpHold `json:"h"`
	Replay int           `json:"rp"`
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

// release frees the reservation of an ACTIVE hold. A hold that is already over (released, expired or captured)
// stays as it is. Redis remembers such a hold only for a while, so an unknown hold is not an error either.
func (s *redisHoldStore) release(ctx context.Context, tenantID, holdID string) error {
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
		return err
	}
	switch result.Err {
	case "", "HOLD_NOT_FOUND":
		return nil
	case "NOT_SEEDED":
		return errRedisBalancesUnavailable
	default:
		return &holdError{status: http.StatusConflict, message: "wallet hold release failed: " + result.Err}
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

// reserveInRedis reserves the hold in Redis. It returns errRedisBalancesUnavailable when the HTTP API must
// serve the call instead.
func (p *Plugin) reserveInRedis(ctx context.Context, tenantID string, payload reserveRequest) (string, int, error) {
	if p.redisHolds == nil {
		return "", 0, errRedisBalancesUnavailable
	}
	amountMicro, err := amountToMicro(payload.Amount)
	if err != nil {
		return "", http.StatusBadRequest, err
	}
	// Cancelling halfway could leave a hold in Redis that no caller knows about.
	redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
	defer cancel()
	hold, replay, err := p.redisHolds.reserve(redisCtx, tenantID,
		TenantFunding{AccountID: payload.AccountID, WalletID: payload.WalletID},
		payload.RequestID, amountMicro, payload.AllowOverage, time.Duration(payload.TTLSeconds)*time.Second)
	if err != nil {
		return "", holdErrorStatus(err), err
	}
	if replay {
		return hold.ID, http.StatusOK, nil
	}
	return hold.ID, http.StatusCreated, nil
}

// releaseInRedis releases the hold in Redis, even when the request was cancelled, and tries again when Redis
// fails. Releasing twice is safe: the second call finds the hold already released. It returns
// errRedisBalancesUnavailable when the HTTP API must serve the call instead.
func (p *Plugin) releaseInRedis(ctx context.Context, tenantID, holdID string) (int, error) {
	if p.redisHolds == nil {
		return 0, errRedisBalancesUnavailable
	}
	var err error
	for attempt := 0; attempt < redisReleaseAttempts; attempt++ {
		redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
		err = p.redisHolds.release(redisCtx, tenantID, holdID)
		cancel()
		if err == nil {
			return http.StatusOK, nil
		}
		if holdErrorStatus(err) != http.StatusServiceUnavailable || errors.Is(err, errRedisBalancesUnavailable) {
			break
		}
	}
	return holdErrorStatus(err), err
}

func holdErrorStatus(err error) int {
	var failure *holdError
	if errors.As(err, &failure) {
		return failure.status
	}
	return http.StatusServiceUnavailable
}
