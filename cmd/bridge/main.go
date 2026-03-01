package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"google.golang.org/grpc"

	bridgev1 "github.com/ilvar/kafka-grpc-bridge/gen/proto/bridge/v1"
	"github.com/ilvar/kafka-grpc-bridge/internal/bridge"
	"github.com/ilvar/kafka-grpc-bridge/internal/config"
	"github.com/ilvar/kafka-grpc-bridge/internal/filter"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	logger := setupLogger(cfg.Log)

	forwardFilter, err := filter.NewFilter(cfg.Forward.Mode, cfg.Forward.Topics, cfg.Forward.Patterns)
	if err != nil {
		logger.Error("failed to create forward filter", "err", err)
		os.Exit(1)
	}

	receiveFilter, err := filter.NewFilter(cfg.Receive.Mode, cfg.Receive.Topics, cfg.Receive.Patterns)
	if err != nil {
		logger.Error("failed to create receive filter", "err", err)
		os.Exit(1)
	}

	mapper := bridge.NewTopicMapper(cfg.TopicMapping)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var ready atomic.Bool

	if cfg.HealthAddr != "" {
		go func() {
			if err := bridge.StartHealthServer(ctx, cfg.HealthAddr, &ready, logger); err != nil {
				logger.Error("health server error", "err", err)
			}
		}()
	}

	switch cfg.Mode {
	case "server":
		if err := runServer(ctx, cfg, forwardFilter, receiveFilter, mapper, &ready, logger); err != nil {
			logger.Error("server error", "err", err)
			os.Exit(1)
		}
	case "client":
		if err := bridge.RunClient(ctx, cfg, forwardFilter, receiveFilter, mapper, &ready, logger); err != nil {
			logger.Error("client error", "err", err)
			os.Exit(1)
		}
	}
}

func runServer(ctx context.Context, cfg *config.Config, forwardFilter, receiveFilter filter.TopicFilter, mapper *bridge.TopicMapper, ready *atomic.Bool, logger *slog.Logger) error {
	lis, err := net.Listen("tcp", cfg.GRPC.ListenAddr)
	if err != nil {
		return err
	}

	srv := grpc.NewServer()
	bridgev1.RegisterBridgeServiceServer(srv, &bridge.Server{
		Cfg:           cfg,
		ForwardFilter: forwardFilter,
		ReceiveFilter: receiveFilter,
		Mapper:        mapper,
		Logger:        logger,
	})

	go func() {
		<-ctx.Done()
		logger.Info("shutting down gRPC server")
		srv.GracefulStop()
	}()

	ready.Store(true)
	logger.Info("gRPC server listening", "addr", cfg.GRPC.ListenAddr)
	return srv.Serve(lis)
}

func setupLogger(cfg config.LogConfig) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level}

	var handler slog.Handler
	if cfg.Format == "json" {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	} else {
		handler = slog.NewTextHandler(os.Stderr, opts)
	}

	return slog.New(handler)
}
