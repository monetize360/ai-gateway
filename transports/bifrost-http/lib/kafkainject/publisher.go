package kafkainject

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bytedance/sonic"
)

// UsagePublisher publishes InferenceUsage messages via the shared Kafka producer pool.
// Method signature matches governance.UsageEventPublisher without importing that package.
type UsagePublisher struct {
	pool *Pool
}

// NewUsagePublisher creates a publisher for the standard per-tenant usage topic.
func NewUsagePublisher(pool *Pool) *UsagePublisher {
	return &UsagePublisher{pool: pool}
}

// PublishUsage produces an InferenceUsage message without datasource or mobject validation.
// Usage that Kafka does not take is kept in memory and sent later, which counts as published. An error means the
// event is lost: it is invalid, or the buffer is full or closed.
func (p *UsagePublisher) PublishUsage(ctx context.Context, tenantID, key string, message map[string]any) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("kafka usage publisher not configured")
	}
	if strings.TrimSpace(tenantID) == "" {
		return fmt.Errorf("tenantID is required")
	}
	if message == nil {
		return fmt.Errorf("message is required")
	}

	payload, err := sonic.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to serialize usage message: %w", err)
	}
	if len(payload) > MaxMessageBytes {
		return fmt.Errorf("usage message exceeds max size")
	}

	record := usageRecord{key: key, payload: payload}
	if p.pool.usage.waiting(tenantID) {
		return p.pool.usage.add(tenantID, record, nil)
	}

	publishCtx, cancel := context.WithTimeout(ctx, ProduceTimeout+2*time.Second)
	defer cancel()
	entry, err := p.pool.GetOrCreateStandard(tenantID)
	if err == nil {
		_, _, _, err = ProduceSync(publishCtx, entry, key, payload)
	}
	if err == nil {
		return nil
	}
	if bufferErr := p.pool.usage.add(tenantID, record, err); bufferErr != nil {
		return errors.Join(err, bufferErr)
	}
	return nil
}

// PublishAlert produces a billing-alert message. The Kafka key is the notification id.
func (p *UsagePublisher) PublishAlert(ctx context.Context, tenantID, key string, message map[string]any) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("kafka alert publisher not configured")
	}
	if strings.TrimSpace(tenantID) == "" {
		return fmt.Errorf("tenantID is required")
	}
	if message == nil {
		return fmt.Errorf("message is required")
	}

	publishCtx, cancel := context.WithTimeout(ctx, ProduceTimeout+2*time.Second)
	defer cancel()

	entry, err := p.pool.GetOrCreateBillingAlert(tenantID)
	if err != nil {
		return err
	}

	payload, err := sonic.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to serialize billing alert: %w", err)
	}
	if len(payload) > MaxMessageBytes {
		return fmt.Errorf("billing alert message exceeds max size")
	}

	_, _, _, err = ProduceSync(publishCtx, entry, key, payload)
	return err
}

// PublishBalance produces one balance update (a wallet hold change that Redis already applied)
// for MPilot's balance engine. The key is the wallet id so one wallet's changes stay ordered.
func (p *UsagePublisher) PublishBalance(ctx context.Context, tenantID, key string, payload []byte) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("kafka balance publisher not configured")
	}
	if strings.TrimSpace(tenantID) == "" {
		return fmt.Errorf("tenantID is required")
	}
	if len(payload) == 0 || len(payload) > MaxMessageBytes {
		return fmt.Errorf("balance message is empty or exceeds max size")
	}

	publishCtx, cancel := context.WithTimeout(ctx, ProduceTimeout+2*time.Second)
	defer cancel()

	entry, err := p.pool.GetOrCreateBalance(tenantID)
	if err != nil {
		return err
	}
	_, _, _, err = ProduceSync(publishCtx, entry, key, payload)
	return err
}
