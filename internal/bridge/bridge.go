package bridge

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	bridgev1 "github.com/ilvar/kafka-grpc-bridge/gen/proto/bridge/v1"
	"github.com/ilvar/kafka-grpc-bridge/internal/config"
	"github.com/ilvar/kafka-grpc-bridge/internal/filter"
	kafkapkg "github.com/ilvar/kafka-grpc-bridge/internal/kafka"
)

// BidiStream abstracts both server-side and client-side gRPC streams.
type BidiStream interface {
	Send(*bridgev1.StreamMessage) error
	Recv() (*bridgev1.StreamMessage, error)
}

type pendingEntry struct {
	records []*kgo.Record
}

// RunBridge orchestrates the bidirectional bridge with end-to-end acks.
// It runs 5 goroutines: writer, reader, consumer, sender, receiver.
func RunBridge(ctx context.Context, stream BidiStream, consumer, producer *kgo.Client,
	forwardFilter, receiveFilter filter.TopicFilter, mapper *TopicMapper,
	cfg *config.Config, logger *slog.Logger) error {

	outCh := make(chan []*kgo.Record, cfg.Batching.ChanSize)
	envSendCh := make(chan *bridgev1.StreamMessage, cfg.Batching.ChanSize)
	ackSendCh := make(chan *bridgev1.StreamMessage, cfg.Ack.MaxPending)
	recvEnvCh := make(chan *bridgev1.KafkaEnvelope, cfg.Batching.ChanSize)
	recvAckCh := make(chan *bridgev1.Ack, cfg.Ack.MaxPending)

	g, ctx := errgroup.WithContext(ctx)

	// Writer: sole stream.Send() caller. Ack priority prevents deadlock.
	g.Go(func() error {
		return runWriter(ctx, stream, ackSendCh, envSendCh, logger)
	})

	// Reader: sole stream.Recv() caller. Dispatches to recvEnvCh or recvAckCh.
	g.Go(func() error {
		defer close(recvEnvCh)
		defer close(recvAckCh)
		return runReader(ctx, stream, recvEnvCh, recvAckCh, logger)
	})

	// Consumer: polls Kafka and sends batches to outCh. Does not commit.
	g.Go(func() error {
		kafkapkg.RunConsumer(ctx, consumer, forwardFilter, outCh, logger)
		close(outCh)
		return nil
	})

	// Sender: batches records, sends envelopes, processes acks, commits.
	g.Go(func() error {
		return runSender(ctx, consumer, outCh, envSendCh, recvAckCh, mapper, cfg, logger)
	})

	// Receiver: receives envelopes, produces to local Kafka, sends acks.
	g.Go(func() error {
		return runReceiver(ctx, producer, recvEnvCh, ackSendCh, receiveFilter, mapper, logger)
	})

	return g.Wait()
}

func runWriter(ctx context.Context, stream BidiStream, ackCh, envCh <-chan *bridgev1.StreamMessage, logger *slog.Logger) error {
	for {
		// Priority: drain acks first to unblock remote sender.
		select {
		case msg, ok := <-ackCh:
			if !ok {
				return nil
			}
			if err := stream.Send(msg); err != nil {
				return fmt.Errorf("send ack: %w", err)
			}
		default:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case msg, ok := <-ackCh:
				if !ok {
					return nil
				}
				if err := stream.Send(msg); err != nil {
					return fmt.Errorf("send ack: %w", err)
				}
			case msg, ok := <-envCh:
				if !ok {
					return nil
				}
				if err := stream.Send(msg); err != nil {
					return fmt.Errorf("send envelope: %w", err)
				}
			}
		}
	}
}

func runReader(ctx context.Context, stream BidiStream, envCh chan<- *bridgev1.KafkaEnvelope, ackCh chan<- *bridgev1.Ack, logger *slog.Logger) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("recv: %w", err)
		}

		switch m := msg.Msg.(type) {
		case *bridgev1.StreamMessage_Envelope:
			select {
			case envCh <- m.Envelope:
			case <-ctx.Done():
				return ctx.Err()
			}
		case *bridgev1.StreamMessage_Ack:
			select {
			case ackCh <- m.Ack:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

func runSender(ctx context.Context, consumer *kgo.Client, outCh <-chan []*kgo.Record,
	envSendCh chan<- *bridgev1.StreamMessage, recvAckCh <-chan *bridgev1.Ack,
	mapper *TopicMapper, cfg *config.Config, logger *slog.Logger) error {

	timer := time.NewTimer(cfg.Batching.MaxWait)
	defer timer.Stop()

	var buf []*kgo.Record
	var seq uint64
	pending := make(map[uint64]pendingEntry)

	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		seq++
		env := BatchToEnvelope(buf, mapper, seq)
		msg := &bridgev1.StreamMessage{
			Msg: &bridgev1.StreamMessage_Envelope{Envelope: env},
		}

		pending[seq] = pendingEntry{records: buf}
		buf = nil // new slice — old one is referenced by pending

		select {
		case envSendCh <- msg:
		case <-ctx.Done():
			return ctx.Err()
		}

		logger.Debug("sent envelope", "seq", seq, "records", len(env.Records))
		timer.Reset(cfg.Batching.MaxWait)
		return nil
	}

	processAck := func(ack *bridgev1.Ack) {
		entry, ok := pending[ack.Seq]
		if !ok {
			logger.Warn("received ack for unknown seq", "seq", ack.Seq)
			return
		}
		if err := consumer.CommitRecords(ctx, entry.records...); err != nil {
			logger.Error("commit records failed", "seq", ack.Seq, "err", err)
		} else {
			logger.Debug("committed records after ack", "seq", ack.Seq, "records", len(entry.records))
		}
		delete(pending, ack.Seq)
	}

	for {
		// Back-pressure: if pending is at max, only process acks (don't read new records).
		if len(pending) >= cfg.Ack.MaxPending {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case ack, ok := <-recvAckCh:
				if !ok {
					return nil
				}
				processAck(ack)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case ack, ok := <-recvAckCh:
			if !ok {
				return nil
			}
			processAck(ack)
		case records, ok := <-outCh:
			if !ok {
				return flush()
			}
			buf = append(buf, records...)
			if len(buf) >= cfg.Batching.MaxSize {
				if err := flush(); err != nil {
					return err
				}
			}
		case <-timer.C:
			if err := flush(); err != nil {
				return err
			}
			timer.Reset(cfg.Batching.MaxWait)
		}
	}
}

func runReceiver(ctx context.Context, producer *kgo.Client, recvEnvCh <-chan *bridgev1.KafkaEnvelope,
	ackSendCh chan<- *bridgev1.StreamMessage, receiveFilter filter.TopicFilter,
	mapper *TopicMapper, logger *slog.Logger) error {

	var produceErr atomic.Pointer[error]

	for env := range recvEnvCh {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		records := EnvelopeToRecords(env)
		produced := 0
		for _, r := range records {
			if receiveFilter.Matches(r.Topic) {
				r.Topic = mapper.Map(r.Topic)
				producer.Produce(ctx, r, func(_ *kgo.Record, err error) {
					if err != nil {
						produceErr.CompareAndSwap(nil, &err)
					}
				})
				produced++
			}
		}

		if err := producer.Flush(ctx); err != nil {
			return fmt.Errorf("flush produce: %w", err)
		}
		if e := produceErr.Load(); e != nil {
			return fmt.Errorf("produce: %w", *e)
		}

		// Send ack back to remote sender.
		ackMsg := &bridgev1.StreamMessage{
			Msg: &bridgev1.StreamMessage_Ack{
				Ack: &bridgev1.Ack{Seq: env.Seq},
			},
		}
		select {
		case ackSendCh <- ackMsg:
			logger.Debug("sent ack", "seq", env.Seq, "records", produced)
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}
