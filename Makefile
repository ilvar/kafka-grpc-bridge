.PHONY: proto build test integration-test clean

proto:
	PATH="$$PATH:$$(go env GOPATH)/bin" protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/bridge/v1/bridge.proto
	mv proto/bridge/v1/*.pb.go gen/proto/bridge/v1/

build:
	go build -o bin/kafka-grpc-bridge ./cmd/bridge

test:
	go test ./internal/...

integration-test:
	./scripts/run-tests.sh

clean:
	rm -rf bin/
