# CLAUDE.md

## Project Overview

Go application bridging Kafka messages between two clusters via gRPC bidirectional streaming. Single binary, configured as `server` or `client` via YAML.

## Build & Test

```bash
make build             # Build binary to bin/kafka-grpc-bridge
make test              # Unit tests (./internal/...)
make proto             # Regenerate protobuf (needs protoc + plugins in PATH)
make integration-test  # Full Docker-based integration suite
```

## Key Architecture

- **Entrypoint**: `cmd/bridge/main.go` — parses `-config` flag, sets up filters/mapper, runs server or client
- **Proto**: `proto/bridge/v1/bridge.proto` → generated into `gen/proto/bridge/v1/`
- **Config**: `internal/config/config.go` — YAML loader with defaults and validation
- **Filter**: `internal/filter/filter.go` — TopicFilter interface (AllFilter, ExactFilter, RegexFilter)
- **Kafka**: `internal/kafka/` — consumer (poll→channel, manual commit), producer (ProduceSync), auth (SASL)
- **Bridge**: `internal/bridge/` — BidiStream interface abstracts server/client streams; shared RunSender/RunReceiver goroutines; TopicMapper for renaming

## Conventions

- Go module: `github.com/ilvar/kafka-grpc-bridge`
- Kafka client: `github.com/twmb/franz-go` (pure Go, no CGO)
- Logging: `log/slog` (structured, text or JSON format)
- Error handling: wrap with `fmt.Errorf("context: %w", err)`
- Config: YAML via `gopkg.in/yaml.v3`, validated at load time
- No CGO dependencies — builds with `CGO_ENABLED=0`
- Integration tests use `//go:build integration` tag in `tests/` directory

## File Layout

```
cmd/bridge/main.go           # Entrypoint
proto/bridge/v1/              # Proto source
gen/proto/bridge/v1/          # Generated code (committed)
internal/config/              # Config types + loader
internal/filter/              # Topic filtering
internal/kafka/               # Consumer, producer, auth
internal/bridge/              # gRPC bridge logic (bridge, server, client, converter)
configs/                      # YAML configs (examples + docker)
tests/                        # Integration tests (build tag: integration)
tests/mm2/                    # MirrorMaker 2 comparison setup
scripts/                      # Test runner script
```

## Testing

- Unit tests: `go test ./internal/...`
- Integration tests require Docker: `go test -tags integration ./tests/...`
- Integration tests expect kafka1 on `localhost:9092`, kafka2 on `localhost:9094`
- `docker-compose.yml` provides the full environment (kafka1, kafka2, bridge1, bridge2)
