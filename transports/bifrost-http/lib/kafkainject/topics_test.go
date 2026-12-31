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
		name, usagePrefix, wantUsage string
	}{
		{name: "default", wantUsage: "usage_events_"},
		{name: "MPilot's variable", usagePrefix: "usage", wantUsage: "usage_"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("KAFKA_USAGE_TOPIC_PREFIX", tt.usagePrefix)
			t.Setenv(KafkaBootstrapServersEnv, "localhost:9092")
			pool := NewPool(nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
			defer pool.Close()
			usage, err := pool.GetOrCreateStandard(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			if usage.Topic != tt.wantUsage+tenantID {
				t.Fatalf("topic = %s", usage.Topic)
			}
		})
	}
}
