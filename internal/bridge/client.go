package bridge

import (
	"context"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	bridgev1 "github.com/ilvar/kafka-grpc-bridge/gen/proto/bridge/v1"
	"github.com/ilvar/kafka-grpc-bridge/internal/config"
	"github.com/ilvar/kafka-grpc-bridge/internal/filter"
	kafkapkg "github.com/ilvar/kafka-grpc-bridge/internal/kafka"
)

func RunClient(ctx context.Context, cfg *config.Config, forwardFilter, receiveFilter filter.TopicFilter, mapper *TopicMapper, ready *atomic.Bool, logger *slog.Logger) error {
	rc := cfg.GRPC.Reconnect
	delay := rc.InitialInterval

	for {
		err := runClientOnce(ctx, cfg, forwardFilter, receiveFilter, mapper, ready, logger)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		logger.Warn("stream disconnected, reconnecting", "err", err, "delay", delay)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}

		delay = time.Duration(math.Min(
			float64(delay)*rc.Multiplier,
			float64(rc.MaxInterval),
		))
	}
}

func runClientOnce(ctx context.Context, cfg *config.Config, forwardFilter, receiveFilter filter.TopicFilter, mapper *TopicMapper, ready *atomic.Bool, logger *slog.Logger) error {
	conn, err := grpc.NewClient(
		cfg.GRPC.ConnectAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := bridgev1.NewBridgeServiceClient(conn)
	stream, err := client.BidiStream(ctx)
	if err != nil {
		return err
	}

	consumer, err := kafkapkg.NewConsumer(ctx, cfg.Kafka, cfg.Forward, logger)
	if err != nil {
		return err
	}
	defer consumer.Close()

	producer, err := kafkapkg.NewProducer(cfg.Kafka, logger)
	if err != nil {
		return err
	}
	defer producer.Close()

	if ready != nil {
		ready.Store(true)
		defer ready.Store(false)
	}

	return RunBridge(ctx, stream, consumer, producer, forwardFilter, receiveFilter, mapper, cfg, logger)
}
