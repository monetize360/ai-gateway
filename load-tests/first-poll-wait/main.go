// Waits until the postpaid rating consumer group has lag 0.
// The legacy load generator is not used for this; it keeps its own timer.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", os.Getenv("KAFKA_BOOTSTRAP_SERVERS"), "Kafka bootstrap servers")
	tenantID := flag.String("tenant-id", os.Getenv("TENANT_ID"), "tenant id in the topic and group name")
	timeout := flag.Duration("timeout", 10*time.Minute, "how long to wait for lag 0")
	flag.Parse()

	if strings.TrimSpace(*brokers) == "" || strings.TrimSpace(*tenantID) == "" {
		fmt.Fprintln(os.Stderr, "-brokers and -tenant-id are required")
		os.Exit(2)
	}
	topic := "inference-usage-postpaid_" + strings.TrimSpace(*tenantID)
	group := "mpilot-postpaid-usage-rating-" + strings.TrimSpace(*tenantID)

	client, err := kgo.NewClient(kgo.SeedBrokers(split(*brokers)...), kgo.ClientID("first-poll-wait"))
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
	status, lag := waitForLag(client, group, topic, *timeout)
	fmt.Printf("publish wait group=%s status=%s lag=%d\n", group, status, lag)
	if status != "caught_up" {
		os.Exit(4)
	}
}

func waitForLag(client *kgo.Client, group, topic string, timeout time.Duration) (string, int64) {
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
				return status, 0
			}
		}
		if lastPrinted.IsZero() || now.Sub(lastPrinted) >= 10*time.Second {
			fmt.Printf("publish wait group=%s status=%s lag=%d\n", group, status, lag)
			if err != nil && status != "waiting" {
				fmt.Fprintf(os.Stderr, "publish wait error: %v\n", err)
			}
			lastPrinted = now
		}
		if !now.Before(deadline) {
			if status == "waiting" || status == "" {
				status = "timeout"
			}
			return status, lag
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
