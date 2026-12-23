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

// walletOpsScript is MPilot's wallet-ops.lua, the one Lua contract every writer of the live
// balances runs. RESERVE and RELEASE here behave exactly as they do in MPilot's WalletHoldService.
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

	maxBalanceBucketCount = 256
	holdBucketTagMask     = 0x4d36
)

// errRedisBalancesUnavailable means this call cannot run against Redis (the tenant is not seeded for
// the configured bucket count, the hold is not in Redis, or no balance publisher is wired). The caller
// falls back to MPilot's wallet-hold API, which works on Postgres only and never changes Redis.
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
}

func (e *holdError) Error() string { return e.message }

type redisHoldStore struct {
	client      redis.UniversalClient
	script      *redis.Script
	keyPrefix   string
	bucketCount int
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
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:      address,
			Username:  envValue(config.Username),
			Password:  envValue(config.Password),
			DB:        config.Database,
			TLSConfig: tlsConfig,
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
		client:      client,
		script:      redis.NewScript(walletOpsScript),
		keyPrefix:   keyPrefix,
		bucketCount: bucketCount,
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
	argumentsJSON, err := json.Marshal(arguments)
	if err != nil {
		return nil, &holdError{status: http.StatusInternalServerError, message: "encode wallet operation: " + err.Error()}
	}
	raw, err := s.script.Run(ctx, s.client, []string{prefix + "seeded"},
		prefix, time.Now().UnixMilli(), operation, string(argumentsJSON), int64(holdIDGrace.Seconds()),
		strconv.Itoa(s.bucketCount)).Text()
	if err != nil {
		return nil, &holdError{status: http.StatusServiceUnavailable, message: "live balance store: " + err.Error()}
	}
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
		return "", false, &holdError{status: http.StatusServiceUnavailable, message: "live balance store: " + err.Error()}
	}
	if bucket := extractHoldBucket(holdID, s.bucketCount); bucket >= 0 {
		return s.bucketPrefix(tenantID, bucket), true, nil
	}
	return "", false, nil
}

// reserve creates an ACTIVE hold, or returns the identical one that already exists for the request.
func (s *redisHoldStore) reserve(
	ctx context.Context, tenantID string, funding TenantFunding, requestID string, amountMicro int64, ttl time.Duration,
) (hold *walletOpHold, replay bool, err error) {
	bucket := accountBucket(funding.AccountID, s.bucketCount)
	prefix := s.bucketPrefix(tenantID, bucket)
	result, err := s.run(ctx, prefix, "RESERVE", map[string]any{
		"w":   funding.WalletID,
		"a":   funding.AccountID,
		"r":   requestID,
		"m":   fmt.Sprintf("%d", amountMicro),
		"ov":  0,
		"exp": time.Now().Add(ttl).UnixMilli(),
		"id":  newHoldID(bucket),
	})
	if err != nil {
		return nil, false, err
	}
	switch result.Err {
	case "":
		if result.Hold == nil {
			return nil, false, &holdError{status: http.StatusServiceUnavailable, message: "live balance store returned no hold"}
		}
		return result.Hold, result.Replay == 1, nil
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

// release frees the reservation of an ACTIVE hold. It returns a nil hold when the hold was no
// longer ACTIVE (already released, expired or captured), so nothing changed.
func (s *redisHoldStore) release(ctx context.Context, tenantID, holdID string) (*walletOpHold, error) {
	prefix, found, err := s.resolveHoldPrefix(ctx, tenantID, holdID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errRedisBalancesUnavailable
	}
	result, err := s.run(ctx, prefix, "RELEASE", map[string]any{"id": holdID, "why": "RELEASE"})
	if err != nil {
		return nil, err
	}
	switch result.Err {
	case "":
		if result.Noop == 1 || result.Hold == nil {
			return nil, nil
		}
		return result.Hold, nil
	case "NOT_SEEDED", "HOLD_NOT_FOUND":
		return nil, errRedisBalancesUnavailable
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
	redisCtx, cancel := context.WithTimeout(ctx, time.Duration(p.config.TimeoutMS)*time.Millisecond)
	hold, replay, err := p.redisHolds.reserve(redisCtx, tenantID,
		TenantFunding{AccountID: payload.AccountID, WalletID: payload.WalletID},
		payload.RequestID, amountMicro, time.Duration(payload.TTLSeconds)*time.Second)
	cancel()
	if err != nil {
		return "", holdErrorStatus(err), err
	}
	if replay {
		return p.republishHold(ctx, publisher, tenantID, payload, hold, amountMicro)
	}
	expiresAtMillis := time.Now().Add(time.Duration(payload.TTLSeconds) * time.Second).UnixMilli()
	create := balanceUpdateMessage{
		Reason: "HOLD_RESERVE", Kind: "WALLET", TenantID: tenantID,
		OccurredAtMillis: time.Now().UnixMilli(), WalletID: payload.WalletID,
		ReservedDeltaMicro: amountMicro,
		HoldChanges: []holdChange{{
			Operation: "CREATE", HoldID: hold.ID, AccountID: payload.AccountID,
			RequestID: payload.RequestID, AmountMicro: amountMicro, ExpiresAtMillis: &expiresAtMillis,
		}},
	}
	if err := p.publishBalanceUpdate(ctx, publisher, tenantID, create); err != nil {
		// Postgres never learns of this hold, so take it back out of Redis without a balance event.
		compensateCtx, compensateCancel := context.WithTimeout(context.WithoutCancel(ctx),
			time.Duration(p.config.TimeoutMS)*time.Millisecond)
		defer compensateCancel()
		if _, releaseErr := p.redisHolds.release(compensateCtx, tenantID, hold.ID); releaseErr != nil {
			p.logger.Error("billing reservation: hold %s is reserved in Redis but its balance update failed and it "+
				"could not be released (it expires at its TTL): %v", hold.ID, releaseErr)
		}
		return "", http.StatusServiceUnavailable, fmt.Errorf("publish balance update: %w", err)
	}
	return hold.ID, http.StatusCreated, nil
}

// republishHold sends the CREATE of a hold that already existed, because the call that created it may
// have stopped before publishing. MPilot ignores a CREATE for a hold it already has. The reserved delta
// is zero because this call reserved nothing. The hold is kept when publishing fails: the call that
// created it may be using it.
func (p *Plugin) republishHold(
	ctx context.Context, publisher BalanceEventPublisher, tenantID string, payload reserveRequest,
	hold *walletOpHold, amountMicro int64,
) (string, int, error) {
	expiresAtMillis, err := strconv.ParseInt(hold.ExpiresAt, 10, 64)
	if err != nil {
		return "", http.StatusServiceUnavailable, fmt.Errorf("hold %s has an unreadable expiry %q: %w", hold.ID, hold.ExpiresAt, err)
	}
	create := balanceUpdateMessage{
		Reason: "HOLD_RESERVE", Kind: "WALLET", TenantID: tenantID,
		OccurredAtMillis: time.Now().UnixMilli(), WalletID: payload.WalletID,
		HoldChanges: []holdChange{{
			Operation: "CREATE", HoldID: hold.ID, AccountID: payload.AccountID,
			RequestID: payload.RequestID, AmountMicro: amountMicro, ExpiresAtMillis: &expiresAtMillis,
		}},
	}
	if err := p.publishBalanceUpdate(ctx, publisher, tenantID, create); err != nil {
		return "", http.StatusServiceUnavailable, fmt.Errorf("publish balance update: %w", err)
	}
	return hold.ID, http.StatusOK, nil
}

// releaseHoldWithRetry releases the hold even when the request was cancelled, and tries again when Redis
// fails: the wallet-hold API cannot free a hold that is in Redis. Repeating is safe, because a hold that
// the first attempt did release is no longer found.
func (p *Plugin) releaseHoldWithRetry(ctx context.Context, tenantID, holdID string) (*walletOpHold, error) {
	var hold *walletOpHold
	var err error
	for attempt := 0; attempt < redisReleaseAttempts; attempt++ {
		redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx),
			time.Duration(p.config.TimeoutMS)*time.Millisecond)
		hold, err = p.redisHolds.release(redisCtx, tenantID, holdID)
		cancel()
		if err == nil || errors.Is(err, errRedisBalancesUnavailable) || holdErrorStatus(err) != http.StatusServiceUnavailable {
			break
		}
	}
	return hold, err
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
