package kafka_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// EnsureTopics creates and grows topics. A broker that can't hold the
// partitions says so for the topic alone: that is an error, not a topic
// applied.
func TestEnsureTopics(t *testing.T) {
	brokers := testenv.Kafka(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	prefix := testenv.TopicPrefix()
	adm := kadm.NewClient(cl)
	defer func() { _, _ = adm.DeleteTopics(context.Background(), prefix+"grows") }()

	apply := func(partitions int32) error {
		return kafka.EnsureTopics(ctx, cl, prefix, []kafka.TopicSpec{{Name: "grows", Partitions: partitions, Retention: time.Hour}}, 1)
	}
	for _, step := range []struct{ ask, want int32 }{{1, 1}, {3, 3}, {2, 3}} { // never fewer
		if err := apply(step.ask); err != nil {
			t.Fatalf("%d partitions: %v", step.ask, err)
		}
		// The broker lists what it has just made only a moment later.
		for {
			td, err := adm.ListTopics(ctx, prefix+"grows")
			if err != nil {
				t.Fatalf("want %d partitions: %+v %v", step.want, td, err)
			}
			if len(td[prefix+"grows"].Partitions) == int(step.want) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if err := apply(100_000); err == nil || !strings.Contains(err.Error(), "grow "+prefix+"grows") {
		t.Fatalf("a refused growth: %v", err)
	}
}
