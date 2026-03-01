package bridge

import (
	"log/slog"

	bridgev1 "github.com/ilvar/kafka-grpc-bridge/gen/proto/bridge/v1"
	"github.com/ilvar/kafka-grpc-bridge/internal/config"
	"github.com/ilvar/kafka-grpc-bridge/internal/filter"
	kafkapkg "github.com/ilvar/kafka-grpc-bridge/internal/kafka"
)

type Server struct {
	bridgev1.UnimplementedBridgeServiceServer

	Cfg           *config.Config
	ForwardFilter filter.TopicFilter
	ReceiveFilter filter.TopicFilter
	Mapper        *TopicMapper
	Logger        *slog.Logger
}

func (s *Server) BidiStream(stream bridgev1.BridgeService_BidiStreamServer) error {
	ctx := stream.Context()
	s.Logger.Info("client connected")

	consumer, err := kafkapkg.NewConsumer(ctx, s.Cfg.Kafka, s.Cfg.Forward, s.Logger)
	if err != nil {
		return err
	}
	defer consumer.Close()

	producer, err := kafkapkg.NewProducer(s.Cfg.Kafka, s.Logger)
	if err != nil {
		return err
	}
	defer producer.Close()

	err = RunBridge(ctx, stream, consumer, producer, s.ForwardFilter, s.ReceiveFilter, s.Mapper, s.Cfg, s.Logger)
	s.Logger.Info("client disconnected", "err", err)
	return err
}
