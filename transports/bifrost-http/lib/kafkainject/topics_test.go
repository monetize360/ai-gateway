package kafkainject

import (
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
)

// The defaults and variable names must match app.kafka.*.topic-prefix in MPilot's application.properties.
func TestStandardTopicsMatchMPilot(t *testing.T) {
	const tenantID = "11111111-1111-1111-1111-111111111111"
	tests := []struct {
		name        string
		environment map[string]string
		wantUsage   string
		wantBalance string
	}{
		{name: "defaults", wantUsage: "usage_events_", wantBalance: "m360.balance.update_"},
		{
			name: "MPilot's variables",
			environment: map[string]string{
				"KAFKA_USAGE_TOPIC_PREFIX": "usage", "KAFKA_BALANCE_UPDATE_TOPIC_PREFIX": "balance", "KAFKA_BALANCE_TOPIC_PREFIX": "old",
			},
			wantUsage: "usage_", wantBalance: "balance_",
		},
		{
			name:        "earlier gateway variable",
			environment: map[string]string{"KAFKA_BALANCE_TOPIC_PREFIX": "old"},
			wantUsage:   "usage_events_", wantBalance: "old_",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{"KAFKA_USAGE_TOPIC_PREFIX", "KAFKA_BALANCE_UPDATE_TOPIC_PREFIX", "KAFKA_BALANCE_TOPIC_PREFIX"} {
				t.Setenv(name, tt.environment[name])
			}
			t.Setenv(KafkaBootstrapServersEnv, "localhost:9092")
			pool := NewPool(nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
			defer pool.Close()
			usage, err := pool.GetOrCreateStandard(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			balance, err := pool.GetOrCreateBalance(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			if usage.Topic != tt.wantUsage+tenantID || balance.Topic != tt.wantBalance+tenantID {
				t.Fatalf("topics = %s, %s", usage.Topic, balance.Topic)
			}
		})
	}
}
