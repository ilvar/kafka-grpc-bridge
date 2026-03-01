FROM golang:1.25-alpine AS builder
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o kafka-grpc-bridge ./cmd/bridge

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /build/kafka-grpc-bridge .
ENTRYPOINT ["/app/kafka-grpc-bridge"]
