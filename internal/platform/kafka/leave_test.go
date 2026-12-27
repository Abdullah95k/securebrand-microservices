package kafka

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A handler that waits before any work leaves its record as its consumer
// stops: at once, not committed, and the next consumer of the partition gets
// it again before what comes after it.
func TestLeftRecordKeepsItsPlace(t *testing.T) {
	b := os.Getenv("FBS_TEST_KAFKA_BROKERS")
	if b == "" {
		t.Skip("FBS_TEST_KAFKA_BROKERS not set")
	}
	cfg := ClientConfig{Brokers: strings.Split(b, ","), TopicPrefix: fmt.Sprintf("t%d.", time.Now().UnixNano())}
	const topic = "fbs.test.leave"
	prod, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	for _, v := range []string{"1", "2", "3"} {
		if err := prod.ProduceSync(context.Background(), &kgo.Record{Topic: prod.Topic(topic), Key: []byte("same partition"), Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}
	consume := func(h func(ctx context.Context, v string) error) (stop func() time.Duration) {
		c, err := NewConsumer(ConsumerConfig{ClientConfig: cfg, Group: "leave", Topics: []string{topic}, MaxInflight: 4, DrainTimeout: 30 * time.Second},
			func(ctx context.Context, r *kgo.Record) error { return h(ctx, string(r.Value)) })
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		return func() time.Duration {
			start := time.Now()
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			return time.Since(start)
		}
	}
	started := make(chan string, 6)
	stop := consume(func(ctx context.Context, v string) error {
		started <- v
		if v == "1" {
			return nil
		}
		wait, end := UntilDrain(ctx)
		defer end()
		<-wait.Done()
		if ctx.Err() != nil {
			t.Error("the record's own context ended")
		}
		return ErrLeave
	})
	for range 3 {
		select {
		case <-started:
		case <-time.After(30 * time.Second):
			t.Fatal("not consumed")
		}
	}
	if took := stop(); took > 5*time.Second {
		t.Errorf("the stop took %s", took)
	}
	got := make(chan string, 6)
	stop = consume(func(_ context.Context, v string) error { got <- v; return nil })
	defer stop()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case v := <-got:
			seen[v] = true
		case <-time.After(30 * time.Second):
			t.Fatalf("the next consumer got %v", seen)
		}
	}
	if !seen["2"] || !seen["3"] {
		t.Errorf("the next consumer got %v, want the two left", seen)
	}
}

// Without a consumer (tests, tools) the wait has no end of its own.
func TestUntilDrainWithoutAConsumer(t *testing.T) {
	ctx, end := UntilDrain(context.Background())
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	end()
	if ctx.Err() == nil {
		t.Fatal("not ended")
	}
}
