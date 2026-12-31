package kafkainject

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var errKafkaDown = errors.New("kafka is down")

// fakeKafka fails the tenants that are down and records what it takes from the others.
type fakeKafka struct {
	mu    sync.Mutex
	down  map[string]bool
	taken map[string][]string
}

func (k *fakeKafka) send(tenantID string, records []usageRecord) []error {
	k.mu.Lock()
	defer k.mu.Unlock()
	errs := make([]error, len(records))
	for i, record := range records {
		switch {
		case string(record.payload) == "too large":
			errs[i] = kerr.MessageTooLarge
		case k.down[tenantID]:
			errs[i] = errKafkaDown
		default:
			k.taken[tenantID] = append(k.taken[tenantID], string(record.payload))
		}
	}
	return errs
}

func (k *fakeKafka) setDown(tenantID string, down bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.down[tenantID] = down
}

func (k *fakeKafka) got(tenantID string) []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.taken[tenantID]...)
}

func newTestBuffer(t *testing.T, down ...string) (*usageBuffer, *fakeKafka) {
	kafka := &fakeKafka{down: map[string]bool{}, taken: map[string][]string{}}
	for _, tenantID := range down {
		kafka.down[tenantID] = true
	}
	buffer := newUsageBuffer(kafka.send, bifrost.NewDefaultLogger(schemas.LogLevelError))
	buffer.retryInterval = 5 * time.Millisecond
	t.Cleanup(func() { buffer.close(0) })
	return buffer, kafka
}

func TestUsageBuffer_SendsEverythingOnceKafkaIsBack(t *testing.T) {
	buffer, kafka := newTestBuffer(t, "a")
	const events = 2*usageRetryBatch + 7
	want := make([]string, 0, events)
	for i := range events {
		payload := fmt.Sprint(i)
		want = append(want, payload)
		require.NoError(t, buffer.add("a", usageRecord{key: "k", payload: []byte(payload)}, errKafkaDown))
	}
	time.Sleep(30 * time.Millisecond)
	assert.Empty(t, kafka.got("a"))
	assert.True(t, buffer.waiting("a"))

	kafka.setDown("a", false)
	require.Eventually(t, func() bool { return !buffer.waiting("a") }, 5*time.Second, time.Millisecond)
	assert.ElementsMatch(t, want, kafka.got("a"))
	assert.Zero(t, buffer.count)
	assert.Zero(t, buffer.bytes)
}

func TestUsageBuffer_OneTenantDoesNotHoldUpAnother(t *testing.T) {
	buffer, kafka := newTestBuffer(t, "a")
	require.NoError(t, buffer.add("a", usageRecord{payload: []byte("1")}, errKafkaDown))
	require.NoError(t, buffer.add("b", usageRecord{payload: []byte("too large")}, errKafkaDown))
	require.NoError(t, buffer.add("b", usageRecord{payload: []byte("2")}, errKafkaDown))
	require.Eventually(t, func() bool { return !buffer.waiting("b") }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{"2"}, kafka.got("b"))
	assert.True(t, buffer.waiting("a"))
}

func TestUsageBuffer_RefusesUsageWhenFullOrClosed(t *testing.T) {
	buffer, _ := newTestBuffer(t, "a")
	record := usageRecord{payload: []byte("1")}
	buffer.maxBytes = record.size()
	require.NoError(t, buffer.add("a", record, errKafkaDown))
	require.ErrorIs(t, buffer.add("a", record, errKafkaDown), errUsageBufferFull)
	buffer.close(0)
	require.ErrorIs(t, buffer.add("a", record, errKafkaDown), errUsageBufferClosed)
	buffer.workers.Wait()
}

func TestUsageBuffer_CloseSendsWhatWaits(t *testing.T) {
	buffer, kafka := newTestBuffer(t, "a")
	buffer.retryInterval = time.Hour
	require.NoError(t, buffer.add("a", usageRecord{payload: []byte("1")}, errKafkaDown))
	kafka.setDown("a", false)
	buffer.close(5 * time.Second)
	assert.Equal(t, []string{"1"}, kafka.got("a"))
	assert.Zero(t, buffer.count)
}

// TestPublishUsage_LiveKafkaOutage stops and starts a real broker. Set KAFKA_TEST_CONTAINER to a disposable Docker
// container of apache/kafka that serves KAFKA_BOOTSTRAP_SERVERS, inside and outside.
func TestPublishUsage_LiveKafkaOutage(t *testing.T) {
	container := os.Getenv("KAFKA_TEST_CONTAINER")
	if container == "" {
		t.Skip("KAFKA_TEST_CONTAINER is not set")
	}
	docker := func(command string) {
		out, err := exec.Command("docker", command, container).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	tenantID := fmt.Sprintf("live-%d", time.Now().UnixNano())
	pool := NewPool(nil, bifrost.NewDefaultLogger(schemas.LogLevelInfo))
	defer pool.Close()
	publisher := NewUsagePublisher(pool)
	publish := func(id string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, publisher.PublishUsage(ctx, tenantID, "account", map[string]any{"externalTransactionId": id}))
	}

	entry, err := pool.GetOrCreateStandard(tenantID)
	require.NoError(t, err)
	// MPilot creates the topic of a tenant; here the first record does.
	creator, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv(KafkaBootstrapServersEnv)), kgo.AllowAutoTopicCreation())
	require.NoError(t, err)
	defer creator.Close()
	require.NoError(t, creator.ProduceSync(context.Background(), &kgo.Record{Topic: entry.Topic, Value: []byte("{}")}).FirstErr())

	publish("before")
	require.False(t, pool.usage.waiting(tenantID))
	docker("stop")
	const events = 1500
	for i := range events {
		publish(fmt.Sprint(i))
	}
	require.True(t, pool.usage.waiting(tenantID))
	time.Sleep(12 * time.Second)
	docker("start")
	require.Eventually(t, func() bool { return !pool.usage.waiting(tenantID) }, 60*time.Second, 100*time.Millisecond)
	publish("after")

	out, err := exec.Command("docker", "exec", container, "/opt/kafka/bin/kafka-console-consumer.sh",
		"--bootstrap-server", os.Getenv(KafkaBootstrapServersEnv), "--topic", entry.Topic,
		"--from-beginning", "--timeout-ms", "8000").Output()
	require.NoError(t, err)
	records := strings.Fields(string(out))
	seen := map[string]bool{}
	for _, record := range records {
		seen[record] = true
	}
	assert.Len(t, seen, events+3)
	t.Logf("%d records for %d events", len(records), len(seen))
}
