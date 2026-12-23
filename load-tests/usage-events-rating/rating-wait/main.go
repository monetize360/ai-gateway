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
// -skip-lag waits for the journal alone, without waiting for rating lag 0 first.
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
	"strconv"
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
	"rated_event":           "revd",
	"wallet_line_item":      "wlid",
	"rated_batch_event":     "revbd:re",
	"rated_batch_line_item": "revbd:wli",
}

func main() {
	brokers := flag.String("brokers", os.Getenv("KAFKA_BOOTSTRAP_SERVERS"), "Kafka bootstrap servers")
	tenantID := flag.String("tenant-id", os.Getenv("TENANT_ID"), "tenant id in the topic, group and Redis key names")
	topicPrefix := flag.String("topic-prefix", envOr("KAFKA_USAGE_TOPIC_PREFIX", "usage_events"),
		"usage topic prefix (app.kafka.usage-event.topic-prefix); the topic is <prefix>_<tenant>")
	ratingGroupPrefix := flag.String("rating-group-prefix", envOr("KAFKA_USAGE_RATING_GROUP_PREFIX", "m360-usage-rating"),
		"rating consumer group prefix (app.kafka.usage-event.rating-group-id-prefix); the group is <prefix>-<tenant>")
	timeout := flag.Duration("timeout", 10*time.Minute, "how long to wait for rating lag 0")
	lagInterval := flag.Duration("lag-interval", time.Second, "how often to read the rating group lag; the observed lag 0 time is only as exact as this")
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
	bucketCount := flag.Int("bucket-count", envInt("APP_RATING_REDIS_COUNTER_BUCKET_COUNT", 1),
		"hash-tag buckets per tenant (app.rating.redis-counter.bucket-count); the journals of every bucket are polled")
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
		waitForRatingLagZero(*brokers, topic, group, *timeout, *lagInterval)
	}
	if !*skipDrain {
		waitForJournalDrain(*journals, *keyPrefix, tenant, *bucketCount, *drainTimeout,
			*redisAddrs, *redisPassword, *redisTLS, *redisCluster)
	}
}

// waitForRatingLagZero prints RATING_LAG_ZERO_AT, or exits with exitLagTimeout.
func waitForRatingLagZero(brokers, topic, group string, timeout, lagInterval time.Duration) {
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
	status, lag, observedAt := waitForLag(client, group, topic, timeout, lagInterval)
	fmt.Printf("rating wait group=%s status=%s lag=%d\n", group, status, lag)
	if status != "caught_up" {
		os.Exit(exitLagTimeout)
	}
	fmt.Printf("RATING_LAG_ZERO_AT=%s\n", stamp(observedAt))
}

func waitForLag(client *kgo.Client, group, topic string, timeout, lagInterval time.Duration) (string, int64, time.Time) {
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
		time.Sleep(lagInterval)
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
func waitForJournalDrain(journalList, keyPrefix, tenantID string, bucketCount int, timeout time.Duration,
	redisAddrs, redisPassword string, redisTLS, redisCluster bool) {
	keys, err := journalKeysFor(journalList, keyPrefix, tenantID, bucketCount)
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

	fmt.Printf("waiting for journals %s of tenant %s to drain across %d bucket(s) (timeout %s)\n",
		journalList, tenantID, max(bucketCount, 1), timeout.String())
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

// journalKeysFor returns the keys of every journal in every bucket. With bucketCount <= 1 the tenant has one slot,
// <keyPrefix>:{<tenantId>}: (BalanceRedisKeys.tenantPrefix). Otherwise each bucket b is its own slot,
// <keyPrefix>:{<tenantId>:<b>}: (BalanceRedisKeys.bucketPrefix), and the journals of all buckets must be drained.
func journalKeysFor(journalList, keyPrefix, tenantID string, bucketCount int) ([]journalKeys, error) {
	var prefixes []string
	if bucketCount <= 1 {
		prefixes = []string{keyPrefix + ":{" + tenantID + "}:"}
	} else {
		for bucket := 0; bucket < bucketCount; bucket++ {
			prefixes = append(prefixes, fmt.Sprintf("%s:{%s:%d}:", keyPrefix, tenantID, bucket))
		}
	}
	var keys []journalKeys
	for _, name := range split(journalList) {
		pendingName, known := journalPendingNames[name]
		if !known {
			return nil, fmt.Errorf("unknown journal %q (use rated_event or wallet_line_item)", name)
		}
		for _, prefix := range prefixes {
			pending := prefix + pendingName
			keys = append(keys, journalKeys{
				name:    name,
				pending: pending,
				claimed: pending + ":proc",
				dead:    pending + ":dead",
			})
		}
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

// readJournalBacklog reads each journal of each bucket in its own MULTI/EXEC: the three keys of one journal share a
// hash slot, but keys of different buckets do not, and a cluster rejects a transaction across slots. An entry moves
// from pending to claimed only inside one bucket, so a per-bucket snapshot is enough to not miss it.
func readJournalBacklog(ctx context.Context, client redis.UniversalClient, keys []journalKeys) (journalBacklog, error) {
	var backlog journalBacklog
	for _, journal := range keys {
		var pending, claimed, dead *redis.IntCmd
		_, err := client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pending = pipe.ZCard(ctx, journal.pending)
			claimed = pipe.ZCard(ctx, journal.claimed)
			dead = pipe.ZCard(ctx, journal.dead)
			return nil
		})
		if err != nil {
			return journalBacklog{}, err
		}
		backlog.pending += pending.Val()
		backlog.claimed += claimed.Val()
		backlog.dead += dead.Val()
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

func envInt(name string, fallback int) int {
	value, err := strconv.Atoi(strings.TrimSpace(os.Getenv(name)))
	if err != nil {
		return fallback
	}
	return value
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
