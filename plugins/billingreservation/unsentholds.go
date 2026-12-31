package billingreservation

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// unsentHoldsKey is a hash per tenant of hold updates Kafka did not take: "<holdId>:<operation>" to the
	// message. MPilot's WalletHoldOutbox reads the same key and sends them.
	unsentHoldsKey = "ho"
	// unsentHoldsTTL removes the hash of a tenant whose updates nobody sends any more.
	unsentHoldsTTL = 7 * 24 * time.Hour
	// kafkaPause is how long hold updates of a tenant skip Kafka after it failed, so that an outage does not
	// add the publish timeout to every request.
	kafkaPause = 5 * time.Second
)

// sendHoldUpdate publishes a hold change, and keeps it in Redis for MPilot to send when Kafka does not take
// it. Redis enforces the balances and already has the hold, so the request does not need Kafka. An error
// means that neither took the update.
func (p *Plugin) sendHoldUpdate(
	ctx context.Context, publisher BalanceEventPublisher, tenantID string, message balanceUpdateMessage,
) error {
	if pausedUntil, ok := p.kafkaPausedUntil.Load(tenantID); !ok || time.Now().After(pausedUntil.(time.Time)) {
		publishErr := p.publishBalanceUpdate(ctx, publisher, tenantID, message)
		if publishErr == nil {
			p.kafkaPausedUntil.Delete(tenantID)
			return nil
		}
		p.kafkaPausedUntil.Store(tenantID, time.Now().Add(kafkaPause))
		p.logger.Error("billing reservation: Kafka did not take a balance update of tenant %s, keeping hold updates "+
			"in Redis until MPilot sends them: %v", tenantID, publishErr)
	}
	redisCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(p.config.TimeoutMS)*time.Millisecond)
	defer cancel()
	return p.redisHolds.keepUnsent(redisCtx, tenantID, message)
}

func (s *redisHoldStore) keepUnsent(ctx context.Context, tenantID string, message balanceUpdateMessage) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	key := s.bucketPrefix(tenantID, -1) + unsentHoldsKey
	_, err = s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, change := range message.HoldChanges {
			pipe.HSet(ctx, key, change.HoldID+":"+change.Operation, payload)
		}
		pipe.Expire(ctx, key, unsentHoldsTTL)
		return nil
	})
	if err != nil {
		return balanceStoreError(err)
	}
	return nil
}
