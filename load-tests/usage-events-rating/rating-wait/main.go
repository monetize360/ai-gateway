// Waits for the two end points of a usage rating load run and prints each as a UTC timestamp.
//
//	RATING_LAG_ZERO_AT  the rating consumer group has lag 0 on the tenant usage topic.
//	                    The worker commits the offsets of a poll only after it has debited
//	                    Redis, appended the charge journal entries and published the balance
//	                    updates, so lag 0 is the end of the poll that rated the last event.
//
//	JOURNAL_DRAINED_AT  the charge journal that holds the rated events has no pending entry
//	                    and no claimed batch. The drain writes those entries to ClickHouse or
//	                    Postgres, so this is when the last rated event is saved. It is checked
//	                    only after lag 0, when nothing more is being enqueued.
//
// -skip-lag waits for the journal alone. The run script uses it after the warmup, so backlog
// left over from the warmup is not counted in the timed run.
//
// Topic and group follow the worker's naming: {topic-prefix}_{tenantID} and
// {rating-group-prefix}-{tenantID}, read from the worker's own variables
// KAFKA_USAGE_TOPIC_PREFIX and KAFKA_USAGE_RATING_GROUP_PREFIX.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
)

const (
	exitUsage        = 2
	exitLagTimeout   = 4
	exitDrainTimeout = 6

	journalPollInterval = 200 * time.Millisecond
	progressEvery       = 10 * time.Second
)

// journalPendingNames maps a journal to the name of its pending sorted set, as in ChargeJournal.java.
var journalPendingNames = map[string]string{
	"rated_event":      "revd",
	"wallet_line_item": "wlid",
}

func main() {
	brokers := flag.String("brokers", os.Getenv("KAFKA_BOOTSTRAP_SERVERS"), "Kafka bootstrap servers")
	tenantID := flag.String("tenant-id", os.Getenv("TENANT_ID"), "tenant id in the topic, group and Redis key names")
	topicPrefix := flag.String("topic-prefix", envOr("KAFKA_USAGE_TOPIC_PREFIX", "usage_events"),
		"usage topic prefix (app.kafka.usage-event.topic-prefix); the topic is <prefix>_<tenant>")
	ratingGroupPrefix := flag.String("rating-group-prefix", envOr("KAFKA_USAGE_RATING_GROUP_PREFIX", "m360-usage-rating"),
		"rating consumer group prefix (app.kafka.usage-event.rating-group-id-prefix); the group is <prefix>-<tenant>")
	timeout := flag.Duration("timeout", 10*time.Minute, "how long to wait for rating lag 0")
	skipLag := flag.Bool("skip-lag", false, "do not wait for rating lag 0; wait for the journal only")
	skipDrain := flag.Bool("skip-drain", false, "stop after rating lag 0; do not wait for the journal")
	drainTimeout := flag.Duration("drain-timeout", 10*time.Minute, "how long to wait for the journal to drain")
	journals := flag.String("journals", "rated_event",
		"comma-separated journals that must be drained: rated_event, wallet_line_item")
	redisAddrs := flag.String("redis-addrs", defaultRedisAddrs(), "Redis host:port, comma-separated for a cluster")
	redisPassword := flag.String("redis-password", os.Getenv("REDIS_PASSWORD"), "Redis password")
	redisTLS := flag.Bool("redis-tls", envBool("REDIS_SSL_ENABLED"), "connect to Redis over TLS")
	redisCluster := flag.Bool("redis-cluster", envBool("REDIS_CLUSTER"), "Redis is a cluster")
	keyPrefix := flag.String("key-prefix", envOr("APP_RATING_REDIS_COUNTER_KEY_PREFIX", "mpilot:rcounter"),
		"Redis key prefix of the rating counters (app.rating.redis-counter.key-prefix)")
	flag.Parse()

	tenant := strings.TrimSpace(*tenantID)
	if tenant == "" {
		fmt.Fprintln(os.Stderr, "-tenant-id is required")
		os.Exit(exitUsage)
	}
	if !*skipLag && strings.TrimSpace(*brokers) == "" {
		fmt.Fprintln(os.Stderr, "-brokers is required unless -skip-lag is set")
		os.Exit(exitUsage)
	}
	if *skipLag && *skipDrain {
		fmt.Fprintln(os.Stderr, "-skip-lag and -skip-drain together leave nothing to wait for")
		os.Exit(exitUsage)
	}

	if !*skipLag {
		topic := strings.TrimSpace(*topicPrefix) + "_" + tenant
		group := strings.TrimSpace(*ratingGroupPrefix) + "-" + tenant
		waitForRatingLagZero(*brokers, topic, group, *timeout)
	}
	if !*skipDrain {
		waitForJournalDrain(*journals, *keyPrefix, tenant, *drainTimeout,
			*redisAddrs, *redisPassword, *redisTLS, *redisCluster)
	}
}

// waitForRatingLagZero prints RATING_LAG_ZERO_AT, or exits with exitLagTimeout.
func waitForRatingLagZero(brokers, topic, group string, timeout time.Duration) {
	client, err := kgo.NewClient(kgo.SeedBrokers(split(brokers)...), kgo.ClientID("usage-events-rating-wait"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "kafka client: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = client.Ping(pingCtx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "kafka ping failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("waiting for %s lag on %s to reach 0 (timeout %s)\n", group, topic, timeout.String())
	status, lag, observedAt := waitForLag(client, group, topic, timeout)
	fmt.Printf("rating wait group=%s status=%s lag=%d\n", group, status, lag)
	if status != "caught_up" {
		os.Exit(exitLagTimeout)
	}
	fmt.Printf("RATING_LAG_ZERO_AT=%s\n", stamp(observedAt))
}

func waitForLag(client *kgo.Client, group, topic string, timeout time.Duration) (string, int64, time.Time) {
	adm := kadm.NewClient(client)
	deadline := time.Now().Add(timeout)
	var status string
	var lag int64
	lastPrinted := time.Time{}
	for {
		pollCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		lags, err := adm.Lag(pollCtx, group)
		cancel()
		now := time.Now()
		if err != nil {
			status = "error"
			if errors.Is(err, kerr.GroupIDNotFound) {
				status = "group_missing"
			}
		} else {
			lag, status, err = topicLag(lags, group, topic)
			if status == "caught_up" {
				return status, 0, now
			}
		}
		if lastPrinted.IsZero() || now.Sub(lastPrinted) >= progressEvery {
			fmt.Printf("rating wait group=%s status=%s lag=%d\n", group, status, lag)
			if err != nil && status != "waiting" {
				fmt.Fprintf(os.Stderr, "rating wait error: %v\n", err)
			}
			lastPrinted = now
		}
		if !now.Before(deadline) {
			if status == "waiting" || status == "" {
				status = "timeout"
			}
			return status, lag, now
		}
		time.Sleep(time.Second)
	}
}

func topicLag(lags kadm.DescribedGroupLags, group, topic string) (int64, string, error) {
	described, ok := lags[group]
	if !ok {
		return 0, "group_missing", fmt.Errorf("group %s was not returned", group)
	}
	if described.DescribeErr != nil {
		if errors.Is(described.DescribeErr, kerr.GroupIDNotFound) || described.State == "Dead" {
			return 0, "group_missing", described.DescribeErr
		}
		return 0, "error", described.DescribeErr
	}
	if described.State == "Dead" {
		return 0, "group_missing", fmt.Errorf("group %s is Dead", group)
	}
	if described.FetchErr != nil {
		return 0, "error", described.FetchErr
	}
	partitions := described.Lag[topic]
	if len(partitions) == 0 {
		return 0, "topic_missing", fmt.Errorf("topic %s has no lag rows", topic)
	}
	var sum int64
	for _, part := range partitions {
		if part.Err != nil {
			return sum, "error", fmt.Errorf("partition %d: %w", part.Partition, part.Err)
		}
		if part.Lag < 0 {
			return sum, "error", fmt.Errorf("partition %d lag unavailable", part.Partition)
		}
		sum += part.Lag
	}
	if sum == 0 {
		return 0, "caught_up", nil
	}
	return sum, "waiting", nil
}

// journalKeys are the Redis keys of one charge journal of one tenant.
type journalKeys struct {
	name    string
	pending string
	claimed string
	dead    string
}

// journalBacklog adds up the entries of the polled journals.
type journalBacklog struct {
	pending int64
	claimed int64
	dead    int64
}

func (backlog journalBacklog) empty() bool {
	return backlog.pending == 0 && backlog.claimed == 0
}

// waitForJournalDrain prints JOURNAL_DRAINED_AT, or exits with exitDrainTimeout.
func waitForJournalDrain(journalList, keyPrefix, tenantID string, timeout time.Duration,
	redisAddrs, redisPassword string, redisTLS, redisCluster bool) {
	keys, err := journalKeysFor(journalList, keyPrefix, tenantID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(exitUsage)
	}
	client := newRedisClient(split(redisAddrs), redisPassword, redisTLS, redisCluster)
	defer client.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = client.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "redis ping failed: %v\n", err)
		os.Exit(1)
	}

	names := make([]string, 0, len(keys))
	for _, journal := range keys {
		names = append(names, journal.name)
	}
	fmt.Printf("waiting for journals %s of tenant %s to drain (timeout %s)\n",
		strings.Join(names, ","), tenantID, timeout.String())
	status, backlog, observedAt := pollJournals(client, keys, timeout)
	fmt.Printf("journal wait status=%s pending=%d claimed=%d dead=%d\n",
		status, backlog.pending, backlog.claimed, backlog.dead)
	if status != "drained" {
		os.Exit(exitDrainTimeout)
	}
	if backlog.dead > 0 {
		fmt.Fprintf(os.Stderr, "warning: %d journal entries are dead; they were not saved and may include earlier runs\n",
			backlog.dead)
		fmt.Printf("JOURNAL_DEAD=%d\n", backlog.dead)
	}
	fmt.Printf("JOURNAL_DRAINED_AT=%s\n", stamp(observedAt))
}

func journalKeysFor(journalList, keyPrefix, tenantID string) ([]journalKeys, error) {
	var keys []journalKeys
	for _, name := range split(journalList) {
		pendingName, known := journalPendingNames[name]
		if !known {
			return nil, fmt.Errorf("unknown journal %q (use rated_event or wallet_line_item)", name)
		}
		// BalanceRedisKeys.tenantPrefix: <keyPrefix>:{<tenantId>}:; the braces make all keys of the tenant one slot.
		pending := keyPrefix + ":{" + tenantID + "}:" + pendingName
		keys = append(keys, journalKeys{
			name:    name,
			pending: pending,
			claimed: pending + ":proc",
			dead:    pending + ":dead",
		})
	}
	if len(keys) == 0 {
		return nil, errors.New("-journals names no journal")
	}
	return keys, nil
}

// pollJournals returns when no polled journal has a pending entry or a claimed batch. The three counts are read in one
// MULTI/EXEC, so an entry the drain moves from pending to claimed between two reads cannot be missed.
func pollJournals(client redis.UniversalClient, keys []journalKeys, timeout time.Duration) (string, journalBacklog, time.Time) {
	deadline := time.Now().Add(timeout)
	var last journalBacklog
	status := "waiting"
	lastPrinted := time.Time{}
	for {
		readCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		current, err := readJournalBacklog(readCtx, client, keys)
		cancel()
		now := time.Now()
		if err != nil {
			status = "error"
			if lastPrinted.IsZero() || now.Sub(lastPrinted) >= progressEvery {
				fmt.Fprintf(os.Stderr, "journal wait error: %v\n", err)
			}
		} else {
			last = current
			status = "waiting"
			if current.empty() {
				return "drained", current, now
			}
		}
		if lastPrinted.IsZero() || now.Sub(lastPrinted) >= progressEvery {
			fmt.Printf("journal wait status=%s pending=%d claimed=%d dead=%d\n",
				status, last.pending, last.claimed, last.dead)
			lastPrinted = now
		}
		if !now.Before(deadline) {
			if status == "waiting" {
				status = "timeout"
			}
			return status, last, now
		}
		time.Sleep(journalPollInterval)
	}
}

func readJournalBacklog(ctx context.Context, client redis.UniversalClient, keys []journalKeys) (journalBacklog, error) {
	counts := make([]*redis.IntCmd, 0, len(keys)*3)
	_, err := client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, journal := range keys {
			counts = append(counts,
				pipe.ZCard(ctx, journal.pending),
				pipe.ZCard(ctx, journal.claimed),
				pipe.ZCard(ctx, journal.dead))
		}
		return nil
	})
	if err != nil {
		return journalBacklog{}, err
	}
	var backlog journalBacklog
	for position := 0; position < len(counts); position += 3 {
		backlog.pending += counts[position].Val()
		backlog.claimed += counts[position+1].Val()
		backlog.dead += counts[position+2].Val()
	}
	return backlog, nil
}

func newRedisClient(addrs []string, password string, useTLS, cluster bool) redis.UniversalClient {
	options := &redis.UniversalOptions{Addrs: addrs, Password: password, IsClusterMode: cluster}
	if useTLS {
		options.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return redis.NewUniversalClient(options)
}

// defaultRedisAddrs reads the same REDIS_HOST and REDIS_PORT the worker is configured with.
func defaultRedisAddrs() string {
	return envOr("REDIS_HOST", "localhost") + ":" + envOr("REDIS_PORT", "6379")
}

func stamp(moment time.Time) string {
	return moment.UTC().Format("2006-01-02T15:04:05.000Z")
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func envBool(name string) bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(name)), "true")
}

func split(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
