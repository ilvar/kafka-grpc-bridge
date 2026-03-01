package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ilvar/kafka-grpc-bridge/internal/config"
	"github.com/ilvar/kafka-grpc-bridge/internal/filter"
)

func NewConsumer(ctx context.Context, cfg config.KafkaConfig, f config.FilterConfig, logger *slog.Logger) (*kgo.Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.GroupID),
		kgo.DisableAutoCommit(),
	}

	opts = appendAuthOpts(opts, cfg.Auth)

	switch f.Mode {
	case "all", "":
		opts = append(opts, kgo.ConsumeRegex())
		opts = append(opts, kgo.ConsumeTopics(".*"))
	case "exact":
		opts = append(opts, kgo.ConsumeTopics(f.Topics...))
	case "regex":
		opts = append(opts, kgo.ConsumeRegex())
		opts = append(opts, kgo.ConsumeTopics(f.Patterns...))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}

	return cl, nil
}

// RunConsumer polls records and sends batches to outCh. It commits offsets
// after each batch is handed off to the channel (at-least-once).
func RunConsumer(ctx context.Context, cl *kgo.Client, topicFilter filter.TopicFilter, outCh chan<- []*kgo.Record, logger *slog.Logger) {
	defer cl.Close()

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				logger.Error("fetch error", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
			}
		}

		var batch []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			if topicFilter.Matches(r.Topic) {
				batch = append(batch, r)
			}
		})

		if len(batch) == 0 {
			continue
		}

		select {
		case outCh <- batch:
			cl.CommitUncommittedOffsets(ctx)
			logger.Debug("committed batch", "records", len(batch))
		case <-ctx.Done():
			return
		}
	}
}

func appendAuthOpts(opts []kgo.Opt, auth *config.KafkaAuth) []kgo.Opt {
	if auth == nil {
		return opts
	}

	switch auth.Mechanism {
	case "PLAIN":
		opts = append(opts, kgo.SASL(plain_(auth.Username, auth.Password)))
	case "SCRAM-SHA-256":
		opts = append(opts, kgo.SASL(scramSHA256(auth.Username, auth.Password)))
	case "SCRAM-SHA-512":
		opts = append(opts, kgo.SASL(scramSHA512(auth.Username, auth.Password)))
	}

	return opts
}
