//go:build integration

package tests

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	kafka1Broker = "localhost:9092"
	kafka2Broker = "localhost:9094"
)

func newTestProducer(tb testing.TB, broker string) *kgo.Client {
	tb.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		tb.Fatalf("create producer for %s: %v", broker, err)
	}
	tb.Cleanup(cl.Close)
	return cl
}

func newTestConsumer(tb testing.TB, broker, group string, topics ...string) *kgo.Client {
	tb.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		tb.Fatalf("create consumer for %s: %v", broker, err)
	}
	tb.Cleanup(cl.Close)
	return cl
}

func produceMessages(tb testing.TB, cl *kgo.Client, topic string, count int) {
	tb.Helper()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)
		results := cl.ProduceSync(context.Background(), &kgo.Record{
			Topic: topic,
			Key:   []byte(key),
			Value: []byte(value),
		})
		for _, r := range results {
			if r.Err != nil {
				tb.Fatalf("produce message %d: %v", i, r.Err)
			}
		}
	}
}

func produceOrderedMessages(tb testing.TB, cl *kgo.Client, topic, key string, count int) {
	tb.Helper()
	for i := 0; i < count; i++ {
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, uint32(i))
		results := cl.ProduceSync(context.Background(), &kgo.Record{
			Topic: topic,
			Key:   []byte(key),
			Value: buf,
		})
		for _, r := range results {
			if r.Err != nil {
				tb.Fatalf("produce ordered message %d: %v", i, r.Err)
			}
		}
	}
}

func consumeMessages(tb testing.TB, cl *kgo.Client, expected int, timeout time.Duration) []*kgo.Record {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var records []*kgo.Record
	for len(records) < expected {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			tb.Fatalf("timed out waiting for messages: got %d/%d", len(records), expected)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})
	}
	return records
}

func waitForKafka(tb testing.TB, broker string, timeout time.Duration) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	for {
		cl, err := kgo.NewClient(kgo.SeedBrokers(broker))
		if err == nil {
			cl.Close()
			return
		}
		select {
		case <-ctx.Done():
			tb.Fatalf("kafka %s not ready: %v", broker, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}

func percentile(sorted []time.Duration, p int) time.Duration {
	idx := len(sorted) * p / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
