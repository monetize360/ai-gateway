package kafkainject

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
)

const (
	// maxBufferedUsageBytes limits the usage kept in memory, for all tenants together.
	maxBufferedUsageBytes = 256 << 20
	// usageRecordOverhead is the approximate memory of a buffered event besides its key and payload.
	usageRecordOverhead = 128
	usageRetryBatch     = 1000
	usageRetryInterval  = 5 * time.Second
	// usageFlushTimeout bounds the last attempt to send buffered usage at shutdown.
	usageFlushTimeout       = 10 * time.Second
	usageFlushRetryInterval = 500 * time.Millisecond
)

var (
	errUsageBufferFull   = errors.New("usage buffer is full")
	errUsageBufferClosed = errors.New("usage buffer is closed")
)

type usageRecord struct {
	key     string
	payload []byte
}

func (r usageRecord) size() int {
	return len(r.key) + len(r.payload) + usageRecordOverhead
}

// sendUsageFunc sends records of one tenant and returns one error per record. It returns only when the outcome
// of every record is known, so a record is never handed to the producer again while it still holds it.
type sendUsageFunc func(tenantID string, records []usageRecord) []error

// usageBuffer keeps the usage that Kafka did not take in memory and sends it when Kafka takes it again. Each tenant
// has its own queue and goroutine, which lives while the queue has records, so one tenant's topic cannot hold up
// the others. An event can be sent twice; MPilot charges an externalTransactionId once.
type usageBuffer struct {
	send          sendUsageFunc
	logger        schemas.Logger
	maxBytes      int
	retryInterval time.Duration

	mu     sync.Mutex
	queues map[string][]usageRecord // a tenant has an entry while its goroutine runs
	count  int                      // includes records that are being sent
	bytes  int
	closed bool

	closing chan struct{} // closed when the last flush starts
	stopped chan struct{} // closed when the last flush is over
	workers sync.WaitGroup
}

func newUsageBuffer(send sendUsageFunc, logger schemas.Logger) *usageBuffer {
	return &usageBuffer{
		send:          send,
		logger:        logger,
		maxBytes:      maxBufferedUsageBytes,
		retryInterval: usageRetryInterval,
		queues:        make(map[string][]usageRecord),
		closing:       make(chan struct{}),
		stopped:       make(chan struct{}),
	}
}

// waiting reports whether the tenant has buffered usage. New usage then joins it instead of trying Kafka itself.
func (b *usageBuffer) waiting(tenantID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.queues[tenantID]
	return ok
}

// add keeps a record until Kafka takes it. cause is why Kafka did not take it, or nil when it was not tried.
func (b *usageBuffer) add(tenantID string, record usageRecord, cause error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errUsageBufferClosed
	}
	if b.bytes+record.size() > b.maxBytes {
		return fmt.Errorf("%w (%d events)", errUsageBufferFull, b.count)
	}
	queue, running := b.queues[tenantID]
	b.queues[tenantID] = append(queue, record)
	b.count++
	b.bytes += record.size()
	if !running {
		b.logger.Warn("kafka does not take usage of tenant %s; keeping it in memory until it does: %v", tenantID, cause)
		b.workers.Add(1)
		go b.drain(tenantID)
	}
	return nil
}

// drain sends the tenant's buffered usage until none is left.
func (b *usageBuffer) drain(tenantID string) {
	defer b.workers.Done()
	sent := 0
	failed := true
	for {
		if failed && !b.pause() {
			return
		}
		batch := b.take(tenantID)
		if len(batch) == 0 {
			b.logger.Info("sent %d buffered usage events of tenant %s to kafka", sent, tenantID)
			return
		}
		delivered := b.settle(tenantID, batch, b.send(tenantID, batch))
		sent += delivered
		failed = delivered < len(batch)
	}
}

// pause waits before the next attempt. It returns false when the buffer has stopped.
func (b *usageBuffer) pause() bool {
	select {
	case <-b.stopped:
		return false
	case <-b.closing:
		select {
		case <-b.stopped:
			return false
		case <-time.After(usageFlushRetryInterval):
			return true
		}
	case <-time.After(b.retryInterval):
		return true
	}
}

// take removes the next records from the queue. It ends the tenant's queue when there are none.
func (b *usageBuffer) take(tenantID string) []usageRecord {
	b.mu.Lock()
	defer b.mu.Unlock()
	queue := b.queues[tenantID]
	if len(queue) == 0 {
		delete(b.queues, tenantID)
		return nil
	}
	n := min(len(queue), usageRetryBatch)
	batch := append([]usageRecord(nil), queue[:n]...)
	clear(queue[:n]) // the backing array outlives the records
	b.queues[tenantID] = queue[n:]
	return batch
}

// settle forgets the records that are done and puts the others back. It returns how many are done.
func (b *usageBuffer) settle(tenantID string, batch []usageRecord, errs []error) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	done := 0
	var lastErr error
	for i, record := range batch {
		err := errs[i]
		if err != nil && !errors.Is(err, kerr.MessageTooLarge) {
			b.queues[tenantID] = append(b.queues[tenantID], record)
			lastErr = err
			continue
		}
		if err != nil {
			b.logger.Error("dropped a usage event of tenant %s that kafka never takes: %v", tenantID, err)
		}
		done++
		b.count--
		b.bytes -= record.size()
	}
	if lastErr != nil {
		b.logger.Warn("kafka still does not take usage of tenant %s (%d events of all tenants in memory): %v",
			tenantID, b.count, lastErr)
	}
	return done
}

// close tries once more to send everything, for at most timeout. What is left is lost with the process.
func (b *usageBuffer) close(timeout time.Duration) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	b.mu.Unlock()
	close(b.closing)

	idle := make(chan struct{})
	go func() {
		b.workers.Wait()
		close(idle)
	}()
	select {
	case <-idle:
	case <-time.After(timeout):
	}
	close(b.stopped)

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.count > 0 {
		b.logger.Error("%d usage events were not sent to kafka before shutdown and are lost", b.count)
	}
}

// sendUsage is the sendUsageFunc of the standard usage topic.
func (p *Pool) sendUsage(tenantID string, records []usageRecord) []error {
	errs := make([]error, len(records))
	entry, err := p.GetOrCreateStandard(tenantID)
	if err != nil {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	ctx, cancel := context.WithTimeout(context.Background(), ProduceTimeout)
	defer cancel()
	var pending sync.WaitGroup
	pending.Add(len(records))
	for i, record := range records {
		entry.Client.Produce(ctx, newRecord(entry.Topic, record.key, record.payload), func(_ *kgo.Record, err error) {
			errs[i] = err
			pending.Done()
		})
	}
	pending.Wait()
	return errs
}
