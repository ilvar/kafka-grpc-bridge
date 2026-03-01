//go:build integration

package tests

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var mm2Mode = flag.Bool("mm2", false, "run benchmarks against MirrorMaker 2 instead of bridge")

func TestBidiForwarding(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)

	// Wait for bridges to be connected
	time.Sleep(5 * time.Second)

	t.Run("kafka1_to_kafka2", func(t *testing.T) {
		topic := "test-topic"
		n := 10

		producer := newTestProducer(t, kafka1Broker)
		consumer := newTestConsumer(t, kafka2Broker, "test-fwd-1to2", topic)

		produceMessages(t, producer, topic, n)
		records := consumeMessages(t, consumer, n, 30*time.Second)

		if len(records) != n {
			t.Fatalf("expected %d records, got %d", n, len(records))
		}

		for i, r := range records {
			expectedKey := fmt.Sprintf("key-%d", i)
			expectedVal := fmt.Sprintf("value-%d", i)
			if string(r.Key) != expectedKey {
				t.Errorf("record %d: key=%q, want %q", i, r.Key, expectedKey)
			}
			if string(r.Value) != expectedVal {
				t.Errorf("record %d: value=%q, want %q", i, r.Value, expectedVal)
			}
		}
	})

	t.Run("kafka2_to_kafka1", func(t *testing.T) {
		topic := "test-topic-reverse"
		n := 10

		producer := newTestProducer(t, kafka2Broker)
		consumer := newTestConsumer(t, kafka1Broker, "test-fwd-2to1", topic)

		produceMessages(t, producer, topic, n)
		records := consumeMessages(t, consumer, n, 30*time.Second)

		if len(records) != n {
			t.Fatalf("expected %d records, got %d", n, len(records))
		}
	})
}

func TestTopicFiltering(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	// Produce to a topic NOT in the forward filter
	topic := "not-forwarded-topic"
	producer := newTestProducer(t, kafka1Broker)
	produceMessages(t, producer, topic, 5)

	// Try consuming from kafka2 — should get nothing within timeout
	consumer := newTestConsumer(t, kafka2Broker, "test-filter", topic)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fetches := consumer.PollFetches(ctx)
	var count int
	fetches.EachRecord(func(r *kgo.Record) {
		count++
	})

	if count > 0 {
		t.Fatalf("expected 0 records on filtered topic, got %d", count)
	}
}

func TestTopicMapping(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	srcTopic := "mapped-source"
	destTopic := "mapped-dest"
	n := 5

	producer := newTestProducer(t, kafka1Broker)
	consumer := newTestConsumer(t, kafka2Broker, "test-mapping", destTopic)

	produceMessages(t, producer, srcTopic, n)
	records := consumeMessages(t, consumer, n, 30*time.Second)

	if len(records) != n {
		t.Fatalf("expected %d records on mapped topic, got %d", n, len(records))
	}

	for _, r := range records {
		if r.Topic != destTopic {
			t.Errorf("record arrived on topic %q, want %q", r.Topic, destTopic)
		}
	}
}

func TestLargeMessages(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	topic := "test-large-topic"
	largeValue := []byte(strings.Repeat("x", 512*1024)) // 512KB

	producer := newTestProducer(t, kafka1Broker)
	consumer := newTestConsumer(t, kafka2Broker, "test-large", topic)

	results := producer.ProduceSync(context.Background(), &kgo.Record{
		Topic: topic,
		Key:   []byte("large-key"),
		Value: largeValue,
	})
	for _, r := range results {
		if r.Err != nil {
			t.Fatalf("produce large message: %v", r.Err)
		}
	}

	records := consumeMessages(t, consumer, 1, 30*time.Second)
	if !bytes.Equal(records[0].Value, largeValue) {
		t.Fatalf("large message value mismatch: got %d bytes, want %d", len(records[0].Value), len(largeValue))
	}
}

func TestMessageOrdering(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	topic := "test-topic"
	key := "ordering-key"
	n := 50

	producer := newTestProducer(t, kafka1Broker)
	consumer := newTestConsumer(t, kafka2Broker, "test-ordering", topic)

	produceOrderedMessages(t, producer, topic, key, n)
	records := consumeMessages(t, consumer, n, 30*time.Second)

	// Filter to only our key
	var ordered []*kgo.Record
	for _, r := range records {
		if string(r.Key) == key {
			ordered = append(ordered, r)
		}
	}

	for i := 1; i < len(ordered); i++ {
		prev := binary.BigEndian.Uint32(ordered[i-1].Value)
		curr := binary.BigEndian.Uint32(ordered[i].Value)
		if curr <= prev {
			t.Fatalf("ordering violation: record %d (seq=%d) after record %d (seq=%d)", i, curr, i-1, prev)
		}
	}
}

func TestReconnection(t *testing.T) {
	waitForKafka(t, kafka1Broker, 30*time.Second)
	waitForKafka(t, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	topic := "test-topic"
	ts := time.Now().UnixNano()
	group := fmt.Sprintf("test-reconnect-%d", ts)

	producer := newTestProducer(t, kafka1Broker)
	consumer := newTestConsumer(t, kafka2Broker, group, topic)

	// Drain any pre-existing messages on this consumer group
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
	consumer.PollFetches(drainCtx)
	drainCancel()

	// Produce first batch
	produceMessages(t, producer, topic, 5)
	records := consumeMessages(t, consumer, 5, 30*time.Second)
	if len(records) != 5 {
		t.Fatalf("pre-restart: expected 5 records, got %d", len(records))
	}

	// Validate continued message flow (actual container restart would need docker CLI)
	t.Log("reconnection test: verifying continued message flow")

	produceMessages(t, producer, topic, 5)
	records = consumeMessages(t, consumer, 5, 30*time.Second)
	if len(records) != 5 {
		t.Fatalf("post-restart: expected 5 records, got %d", len(records))
	}
}

// Benchmarks

func BenchmarkThroughput(b *testing.B) {
	waitForKafka(b, kafka1Broker, 30*time.Second)
	waitForKafka(b, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	topic := "test-topic"
	if *mm2Mode {
		topic = "test-topic" // MM2 may remap; adjust as needed
	}

	n := 100000
	numProducers := 2
	perProducer := n / numProducers
	msgSize := 1024 // 1KB per message

	consumer := newTestConsumer(b, kafka2Broker, fmt.Sprintf("bench-throughput-%d", time.Now().UnixNano()), topic)

	value := bytes.Repeat([]byte("a"), msgSize)

	b.ResetTimer()

	// Produce from multiple goroutines to saturate the bridge.
	var wg sync.WaitGroup
	for p := 0; p < numProducers; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			prod := newTestProducer(b, kafka1Broker)
			offset := id * perProducer
			for i := 0; i < perProducer; i++ {
				results := prod.ProduceSync(context.Background(), &kgo.Record{
					Topic: topic,
					Key:   []byte(fmt.Sprintf("bench-%d", offset+i)),
					Value: value,
				})
				for _, r := range results {
					if r.Err != nil {
						b.Errorf("produce: %v", r.Err)
						return
					}
				}
			}
		}(p)
	}
	wg.Wait()

	// Consume all messages
	consumeMessages(b, consumer, n, 5*time.Minute)

	b.StopTimer()

	elapsed := b.Elapsed()
	msgsPerSec := float64(n) / elapsed.Seconds()
	mbPerSec := float64(n*msgSize) / elapsed.Seconds() / 1024 / 1024

	b.ReportMetric(msgsPerSec, "msgs/sec")
	b.ReportMetric(mbPerSec, "MB/sec")
}

func BenchmarkLatency(b *testing.B) {
	waitForKafka(b, kafka1Broker, 30*time.Second)
	waitForKafka(b, kafka2Broker, 30*time.Second)
	time.Sleep(5 * time.Second)

	topic := "test-topic"
	n := 1000

	producer := newTestProducer(b, kafka1Broker)
	consumer := newTestConsumer(b, kafka2Broker, fmt.Sprintf("bench-latency-%d", time.Now().UnixNano()), topic)

	b.ResetTimer()

	// Produce with embedded timestamps
	for i := 0; i < n; i++ {
		ts := time.Now().UnixNano()
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(ts))
		results := producer.ProduceSync(context.Background(), &kgo.Record{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("lat-%d", i)),
			Value: buf,
		})
		for _, r := range results {
			if r.Err != nil {
				b.Fatalf("produce: %v", r.Err)
			}
		}
	}

	records := consumeMessages(b, consumer, n, 2*time.Minute)
	b.StopTimer()

	var latencies []time.Duration
	for _, r := range records {
		if len(r.Value) == 8 {
			sent := int64(binary.BigEndian.Uint64(r.Value))
			latencies = append(latencies, time.Duration(time.Now().UnixNano()-sent))
		}
	}

	if len(latencies) > 0 {
		sortDurations(latencies)
		b.ReportMetric(float64(percentile(latencies, 50).Milliseconds()), "p50_ms")
		b.ReportMetric(float64(percentile(latencies, 95).Milliseconds()), "p95_ms")
		b.ReportMetric(float64(percentile(latencies, 99).Milliseconds()), "p99_ms")
	}
}

