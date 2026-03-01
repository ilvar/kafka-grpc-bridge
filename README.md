# kafka-grpc-bridge

Bridges Kafka messages between two Kafka clusters over a gRPC bidirectional stream. Both sides run the same binary — one configured as gRPC server, the other as client. A single bidi stream carries messages in both directions.

```
kafka1 ← consumer ← bridge1(server) ←──bidi──→ bridge2(client) → consumer → kafka2
kafka1 → producer → bridge1(server) ←──bidi──→ bridge2(client) ← producer ← kafka2
```

## Quick Start

```bash
# Build
make build

# Run as server (connected to kafka cluster 1)
./bin/kafka-grpc-bridge -config configs/server-example.yaml

# Run as client (connected to kafka cluster 2)
./bin/kafka-grpc-bridge -config configs/client-example.yaml
```

## Configuration

YAML config file passed via `-config` flag. See `configs/server-example.yaml` and `configs/client-example.yaml` for full examples.

### Key fields

| Field | Description |
|---|---|
| `mode` | `server` or `client` |
| `grpc.listen_addr` | Server: address to listen on (e.g. `:50051`) |
| `grpc.connect_addr` | Client: server address to connect to |
| `grpc.reconnect` | Client: exponential backoff params (`initial_interval`, `max_interval`, `multiplier`) |
| `kafka.brokers` | Kafka broker addresses |
| `kafka.group_id` | Consumer group ID |
| `kafka.auth` | Optional SASL auth (`mechanism`: PLAIN/SCRAM-SHA-256/SCRAM-SHA-512, `username`, `password`) |
| `forward` | Filter for topics to send from local Kafka to remote (`mode`: all/exact/regex) |
| `receive` | Filter for topics to accept from remote and produce locally |
| `topic_mapping` | Map of source→destination topic name overrides (identity by default) |
| `batching.max_size` | Max records per gRPC envelope before flushing (default 100) |
| `batching.max_wait` | Max time to wait before flushing a partial batch (default 50ms) |
| `batching.chan_size` | Internal channel buffer size (default 64) |
| `ack.max_pending` | Max unacknowledged envelopes before back-pressure (default 100) |
| `ack.ack_timeout` | Timeout waiting for ack before treating as failure (default 30s) |
| `health_addr` | HTTP health endpoint address, e.g. `:8080` (disabled if empty) |
| `log.level` | `debug`, `info`, `warn`, `error` |
| `log.format` | `text` or `json` |

### Topic filtering modes

- **all** — forward/accept all topics
- **exact** — only listed topics (`topics: [...]`)
- **regex** — topics matching any pattern (`patterns: [...]`)

## Project Structure

```
cmd/bridge/main.go              # Entrypoint
proto/bridge/v1/bridge.proto    # gRPC service definition
gen/proto/bridge/v1/            # Generated protobuf/gRPC code
internal/
  config/config.go              # YAML config loader + validation
  filter/filter.go              # Topic filtering (all, exact, regex)
  kafka/
    consumer.go                 # franz-go consumer → channel
    producer.go                 # channel → franz-go producer
    auth.go                     # SASL authentication helpers
  bridge/
    bridge.go                   # BidiStream interface, RunSender/RunReceiver
    server.go                   # gRPC server handler
    client.go                   # gRPC client with reconnection
    converter.go                # kgo.Record ↔ protobuf, TopicMapper
configs/                        # Example and docker config files
```

## Design Decisions

- **At-least-once delivery**: consumer offsets are committed only after the remote side acknowledges successful production (end-to-end acks)
- **Backpressure**: channel buffer (default 64) → HTTP/2 flow control → async produce with linger
- **No partition affinity**: destination uses key-based hashing (franz-go default)
- **Topic mapping**: identity by default, per-topic overrides in config
- **Single stream**: all traffic on one bidi stream; HTTP/2 handles multiplexing

## Development

### Prerequisites

- Go 1.23+
- `protoc` with `protoc-gen-go` and `protoc-gen-go-grpc`
- Docker & Docker Compose (for integration tests)

### Make targets

```bash
make proto             # Regenerate protobuf code
make build             # Build binary to bin/
make test              # Run unit tests
make integration-test  # Run full integration + benchmark suite via Docker
make clean             # Remove build artifacts
```

### Integration Tests

The test suite uses Docker Compose to spin up two Kafka clusters (KRaft, no Zookeeper) and two bridge instances.

```bash
# Full lifecycle: start infra → correctness tests → benchmarks → MM2 comparison
./scripts/run-tests.sh
```

**Correctness tests**: bidirectional forwarding, topic filtering, topic mapping, large messages (1MB), message ordering, reconnection.

**Benchmarks**: throughput (100k messages, msgs/sec + MB/sec), latency (p50/p95/p99).

**MirrorMaker 2 comparison**: same benchmarks run against Kafka MM2 with identity replication for comparison.

### Benchmark Results (vs MirrorMaker 2)

Tested on AMD Ryzen 9 3900X, 100K messages x 1KB, 4 parallel producers, two local Kafka clusters in Docker.

| Metric | Bridge | MirrorMaker 2 |
|---|---|---|
| **Throughput** | **14,112 msgs/sec (13.8 MB/s)** | 8,336 msgs/sec (8.1 MB/s) |
| **Peak CPU** | ~89% (1 core) | ~55% (connector only) |
| **Peak RAM** | ~32 MiB | ~517 MiB (connector only) |
| **Idle RAM** | ~13 MiB | ~435 MiB |

The bridge delivers **69% higher throughput** while using **16x less memory** than MirrorMaker 2, with end-to-end acknowledgment (consumer offsets committed only after remote production is confirmed).

### Installing protoc plugins

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```
