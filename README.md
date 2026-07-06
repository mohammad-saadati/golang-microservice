# Event-Driven Distributed Microservices Platform

A high-throughput, low-latency Go backend for real-time transaction ingestion and processing. Built to demonstrate production-grade patterns: event-driven architecture, distributed rate limiting, observability, and graceful shutdown.

## Architecture

```
                    ┌─────────────────┐
  HTTP / gRPC ─────►│  Ingestion (A)  │────► Kafka
                    │  Rate Limiter   │
                    └────────┬────────┘
                             │ OpenTelemetry
                             ▼
                    ┌─────────────────┐     ┌────────────┐
  Kafka ───────────►│   Worker (B)    │────►│ PostgreSQL │
                    │  Dedup + Pool   │     └────────────┘
                    └────────┬────────┘
                             │
                    WebSocket│ (real-time updates)
                             ▼
                         Clients
```

| Component | Role |
|-----------|------|
| **Service A (Ingestion)** | HTTP + gRPC API accepting transaction streams, publishes to Kafka |
| **Service B (Worker)** | Consumes Kafka, validates, deduplicates via Redis, persists to PostgreSQL |
| **Redis** | Distributed token-bucket rate limiter + deduplication store |
| **Prometheus + Grafana** | Request latency histograms, error rates, DB pool saturation |
| **Jaeger** | Distributed tracing across services |

## Tech Stack

- **HTTP**: Gin
- **gRPC**: Internal service communication
- **Database**: PostgreSQL + GORM
- **Cache / Pub-Sub**: Redis
- **Messaging**: Apache Kafka (`segmentio/kafka-go`)
- **Metrics**: Prometheus
- **Tracing**: OpenTelemetry → OTLP → Jaeger
- **WebSockets**: Gorilla WebSocket (worker service)

## Quick Start

### Prerequisites

- Go 1.22+
- Docker & Docker Compose

### Run the full stack

```bash
docker compose up --build
```

| Service | URL |
|---------|-----|
| Ingestion HTTP | http://localhost:8080 |
| Ingestion gRPC | localhost:9090 |
| Worker HTTP + WS | http://localhost:8081 |
| WebSocket | ws://localhost:8081/ws |
| Prometheus | http://localhost:9091 |
| Grafana | http://localhost:3000 (admin / admin) |
| Jaeger UI | http://localhost:16686 |

### Ingest a transaction

```bash
curl -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "external_id": "tx-001",
    "user_id": "user-42",
    "amount": 149.99,
    "currency": "USD",
    "type": "purchase"
  }'
```

### Local development (without Docker)

1. Start infrastructure: `docker compose up postgres redis kafka jaeger -d`
2. Run services in separate terminals:
   ```bash
   make run-ingestion
   make run-worker
   ```

## Key Features

### Distributed Rate Limiter
Redis-backed token bucket middleware protects ingestion endpoints globally. Configurable via `RATE_LIMIT_RPS` and `RATE_LIMIT_BURST`.

### Worker Pool & Graceful Shutdown
Workers consume from a buffered channel with configurable pool size (`WORKER_POOL_SIZE`). OS signals trigger coordinated shutdown via `sync.WaitGroup` — in-flight jobs complete before exit.

### Deduplication
Redis `SETNX` with TTL ensures idempotent processing of duplicate `external_id` values.

### Observability
- **Prometheus**: `http_requests_total`, `http_request_duration_seconds`, `http_errors_total`, `kafka_messages_*`, `transactions_processed_total`, `db_pool_*`
- **OpenTelemetry**: Spans on ingest and process paths, exportable to any OTLP-compatible backend

## Project Structure

```
cmd/
  ingestion/          # Service A entrypoint
  worker/             # Service B entrypoint
internal/
  broker/             # Kafka producer/consumer
  config/             # Environment-based configuration
  dedup/              # Redis deduplication
  grpcserver/         # gRPC ingestion server
  handler/            # HTTP + WebSocket handlers
  health/             # Liveness/readiness probes
  middleware/         # Metrics + rate limiting
  models/             # Domain models
  repository/         # PostgreSQL persistence (GORM)
  service/            # Business logic
  telemetry/          # OpenTelemetry setup
api/proto/            # Protobuf definitions
deploy/               # Prometheus & Grafana configs
```

## Configuration

All settings are driven by environment variables (see `internal/config/config.go`):

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_PORT` | `8080` | HTTP listen port |
| `GRPC_PORT` | `9090` | gRPC listen port |
| `METRICS_PORT` | `2112` | Prometheus metrics port |
| `POSTGRES_DSN` | local postgres | Worker database connection |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka broker list |
| `KAFKA_TOPIC` | `transactions` | Topic name |
| `WORKER_POOL_SIZE` | `10` | Concurrent worker goroutines |
| `RATE_LIMIT_RPS` | `1000` | Rate limit tokens/sec |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `localhost:4317` | Tracing exporter |

## Resume Highlights

- Designed for **thousands of concurrent requests** using goroutine worker pools and buffered channels without unbounded memory growth
- **Distributed tracing** (OpenTelemetry) across ingestion and worker services to isolate network latency bottlenecks
- **Global rate limiting** via Redis token bucket protects APIs under load
- **Zero data loss shutdown** with signal handling, WaitGroups, and Kafka commit-after-process semantics

## License

MIT
