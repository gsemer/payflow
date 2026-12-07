# PayFlow

**A Go-based payment processing platform exploring production-style backend engineering and distributed systems.**

PayFlow is an open-source reference project built around payment processing concepts such as idempotency, asynchronous event processing, transactional outbox patterns, and observability.

The goal is to build a practical, understandable example of how these components work together in a distributed backend system — and to make it a space where developers can learn, experiment, and contribute.

> **Status:** Active development. PayFlow is a learning and reference project, not a production payment gateway. Do not use it to process real payments or sensitive financial data.

## Architecture

```text
                 ┌──────────────────┐
                 │      Client      │
                 └────────┬─────────┘
                          │
                          ▼
                 ┌──────────────────┐
                 │    Go API        │
                 │                  │
                 │  Middleware      │
                 │  Payment Service │
                 └────────┬─────────┘
                          │
               ┌──────────┴──────────┐
               ▼                     ▼
        ┌─────────────┐       ┌─────────────┐
        │ PostgreSQL  │       │    Redis    │
        │             │       │             │
        │ Payments    │       │   Cache     │
        │ Outbox      │       └─────────────┘
        └──────┬──────┘
               │
               ▼
        ┌─────────────┐
        │   Outbox    │
        │  Publisher  │
        └──────┬──────┘
               │
               ▼
        ┌─────────────┐
        │  Redpanda   │
        │             │
        │ payments.   │
        │ created     │
        └──────┬──────┘
               │
               ▼
        ┌─────────────┐
        │  Consumer   │
        └──────┬──────┘
               │
               ▼
        ┌──────────────────┐
        │    PostgreSQL    │
        │                  │
        │ Processed Events │
        │ Payment Ledger   │
        └──────────────────┘
```

## Current capabilities

- **Payment API:** Create payments through a Go HTTP API.
- **Idempotency:** Idempotency-key handling to prevent duplicate payment creation, including concurrent requests.
- **Transactional outbox:** Persist events alongside payment data and publish them asynchronously.
- **Event-driven processing:** Publish and consume payment events using Redpanda's Kafka-compatible interface.
- **Consumer idempotency:** Track processed events and avoid duplicate ledger processing.
- **PostgreSQL:** Persistent storage and versioned database migrations.
- **Redis:** Cache infrastructure.
- **Observability:** Structured JSON logging and Prometheus metrics.
- **Resilience:** Request ID middleware, panic recovery, readiness checks, and graceful shutdown.
- **Container orchestration:** Docker Compose and Kubernetes deployment configuration.
- **Load testing:** k6 scripts for exercising API endpoints.

## Technology stack

| Area | Technology |
|---|---|
| Language | Go |
| Database | PostgreSQL |
| Cache | Redis |
| Messaging | Redpanda (Kafka-compatible) |
| Metrics | Prometheus |
| Dashboards | Grafana |
| Containers | Docker |
| Orchestration | Kubernetes |
| Load testing | k6 |

## Getting started

### Prerequisites

Install the following before running PayFlow:

- Go
- Docker Desktop with Docker Compose
- golang-migrate CLI (v4)
- Git

### 1. Clone the repository

```bash
git clone https://github.com/ravikirankb/payflow.git
cd payflow
```

### 2. Configure environment variables

Copy the example environment file:

```bash
cp .env.example .env
```

The example configuration uses local development defaults:

```env
PORT=8080

DATABASE_URL=postgres://postgres:postgres@localhost:5432/payflow?sslmode=disable

REDIS_ADDR=localhost:6379

KAFKA_BROKERS=localhost:9092
```

These values are intended for local development. Change them if your local services use different credentials or ports.

### 3. Start infrastructure

Start PostgreSQL, Redis, and Redpanda:

```bash
docker compose -f deployments/docker/docker-compose.yml up -d
```

Verify the containers are running:

```bash
docker ps
```

### 4. Apply database migrations

Make sure the golang-migrate CLI is installed and available in your PATH.

Run:

```bash
make migrate-up
```

Check the current migration version:

```bash
make migrate-version
```

### 5. Start the API

In terminal 1:

```bash
go run ./cmd/api
```

The API starts on port `8080` by default.

### 6. Start the event consumer

In terminal 2:

```bash
go run ./cmd/consumer
```

The consumer listens for payment events published to Redpanda.

### 7. Verify the API

Health check:

```bash
curl http://localhost:8080/health
```

Readiness check:

```bash
curl http://localhost:8080/ready
```

## API

### Create a payment

```
POST /payments
Content-Type: application/json
Idempotency-Key: <client-generated key>

{
  "amount": 5000,
  "currency": "INR"
}
```

- `Idempotency-Key` header is required.
- `amount` must be a positive integer (smallest currency unit, e.g. cents).
- `currency` must be a 3-letter uppercase ISO 4217 code.

**Idempotency contract:**

- Same `Idempotency-Key` with the same request body → returns the original payment again (`201 Created`); no new payment is created.
- Same `Idempotency-Key` with a different request body (different `amount` or `currency`) → `409 Conflict`. An idempotency key is bound to the exact payload it was first used with, so it should only be reused to safely retry that same request, not for a different one.
- Idempotency keys created before this validation existed are exempt from the payload check and will keep returning their original payment regardless of the body sent.

Responses:

| Status | Meaning |
|---|---|
| `201 Created` | Payment created, or an identical request replayed with the same `Idempotency-Key`. |
| `400 Bad Request` | Missing `Idempotency-Key` header, invalid JSON body, or invalid `amount`/`currency`. |
| `409 Conflict` | `Idempotency-Key` reused with a different request body. |
| `500 Internal Server Error` | Unexpected server-side failure. |

## Running tests

Run the Go test suite:

```bash
go test ./...
```

## Load testing

PayFlow includes k6 scripts for exercising API endpoints.

For example:

```bash
k6 run tests/load/payment-create.js
```

Use the scripts against a running local instance. Load-test results depend on your hardware, infrastructure, and test configuration.

## Database migrations

Migration files are maintained under `migrations/`.

Available Make targets:

```bash
make migrate-up
make migrate-version
make migrate-down
```

`migrate-down` rolls back one migration. Use it carefully, especially if your database contains data you want to preserve.

## Stopping local infrastructure

Stop the services:

```bash
docker compose -f deployments/docker/docker-compose.yml down
```

This preserves the named Docker volumes and their data.

To remove the local database and Redis data as well, you would need to remove the volumes explicitly. Do this only if you intend to reset your local environment.

## Project structure

```text
payflow/
├── cmd/
│   ├── api/                 # API application entry point
│   └── consumer/            # Event consumer entry point
├── deployments/
│   └── docker/              # Docker Compose configuration
├── internal/
│   ├── cache/               # Redis integration
│   ├── config/              # Application configuration
│   ├── handler/             # HTTP handlers
│   ├── middleware/          # HTTP middleware
│   ├── repository/          # Data access
│   └── service/             # Business logic
├── migrations/              # Database migrations
├── tests/                   # Load and other tests
├── k8s/                     # Kubernetes manifests
├── Dockerfile
├── Makefile
├── go.mod
└── .env.example
```

## Contributing

Contributions, feedback, and discussions are welcome.

Whether you're interested in Go, backend architecture, distributed systems, messaging, testing, or observability, there's room to participate.

Before submitting a change:

1. Check existing issues and discussions.
2. Keep changes focused and explain the reasoning behind them.
3. Run `go test ./...`.
4. Include or update tests where appropriate.
5. Open a pull request describing the change.

Please see [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.

## Roadmap

Areas for continued development include:

- Improving reliability and failure handling.
- Expanding automated tests and concurrency scenarios.
- Strengthening observability and operational visibility.
- Improving event processing and recovery mechanisms.
- Enhancing Kubernetes deployment and scaling.
- Exploring performance and throughput under load.

## License

This project is licensed under the Apache 2.0 License. See [LICENSE](LICENSE) for details.
