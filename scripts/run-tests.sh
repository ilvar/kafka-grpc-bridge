#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "=== Cleaning up previous runs ==="
docker compose down 2>/dev/null || true
docker compose -f tests/mm2/docker-compose.mm2.yml down 2>/dev/null || true

echo "=== Building bridge binary ==="
go build -o bin/kafka-grpc-bridge ./cmd/bridge

echo "=== Starting bridge infrastructure ==="
docker compose up -d --build
echo "Waiting for Kafka clusters to be healthy..."
docker compose exec kafka1 sh -c 'for i in $(seq 1 30); do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null && exit 0; sleep 2; done; exit 1'
docker compose exec kafka2 sh -c 'for i in $(seq 1 30); do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null && exit 0; sleep 2; done; exit 1'
echo "Kafka clusters ready. Waiting for bridges to connect..."
sleep 10

echo "=== Running correctness tests ==="
go test -v -tags integration -count=1 ./tests/... -timeout 5m

echo "=== Resource usage (bridge, idle) ==="
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"

echo "=== Running benchmark tests (bridge) ==="
# Capture resource usage samples during benchmark
docker stats --no-stream --format "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" > /tmp/bridge-stats.log &
STATS_LOOP_PID=$$
(while kill -0 $STATS_LOOP_PID 2>/dev/null; do docker stats --no-stream --format "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" >> /tmp/bridge-stats.log; sleep 2; done) &
STATS_PID=$!
go test -v -tags integration -run 'Benchmark' -bench 'Benchmark' -benchtime=1x ./tests/... -timeout 5m
kill $STATS_PID 2>/dev/null || true; wait $STATS_PID 2>/dev/null || true

echo "=== Peak resource usage (bridge, under load) ==="
echo "--- bridge containers ---"
grep -E 'bridge1|bridge2' /tmp/bridge-stats.log | sort -t$'\t' -k2 -rn | head -4
echo "--- kafka containers ---"
grep kafka /tmp/bridge-stats.log | sort -t$'\t' -k2 -rn | head -4

echo "=== Stopping bridge infrastructure ==="
docker compose down

echo ""
echo "=== Starting MM2 infrastructure ==="
docker compose -f tests/mm2/docker-compose.mm2.yml up -d
echo "Waiting for Kafka clusters to be healthy..."
docker compose -f tests/mm2/docker-compose.mm2.yml exec kafka1 sh -c 'for i in $(seq 1 30); do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null && exit 0; sleep 2; done; exit 1'
docker compose -f tests/mm2/docker-compose.mm2.yml exec kafka2 sh -c 'for i in $(seq 1 30); do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null && exit 0; sleep 2; done; exit 1'
echo "Kafka clusters ready. Waiting for MM2 to start replicating..."
sleep 30

echo "=== Resource usage (MM2, idle) ==="
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"

echo "=== Running benchmark tests (MM2) ==="
> /tmp/mm2-stats.log
STATS_LOOP_PID=$$
(while kill -0 $STATS_LOOP_PID 2>/dev/null; do docker stats --no-stream --format "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" >> /tmp/mm2-stats.log; sleep 2; done) &
STATS_PID=$!
go test -v -tags integration -run 'Benchmark' -bench 'Benchmark' -benchtime=1x ./tests/... -timeout 5m -mm2
kill $STATS_PID 2>/dev/null || true; wait $STATS_PID 2>/dev/null || true

echo "=== Peak resource usage (MM2, under load) ==="
echo "--- mm2 connector ---"
grep 'mm2-mm2' /tmp/mm2-stats.log | sort -t$'\t' -k2 -rn | head -4
echo "--- kafka containers ---"
grep -E 'mm2-kafka' /tmp/mm2-stats.log | sort -t$'\t' -k2 -rn | head -4

echo "=== Stopping MM2 infrastructure ==="
docker compose -f tests/mm2/docker-compose.mm2.yml down

echo ""
echo "=== All tests complete ==="
echo "Compare bridge vs MM2 benchmark results above."
