# PayFlow — Architecture (Phase 1)

Evidence legend used throughout: **SOURCE VERIFIED**, **TEST VERIFIED**, **DEFECT CANDIDATE**, **ARCHITECTURAL LIMITATION**, **INTENTIONAL SIMPLIFICATION**, **UNVERIFIED** (definitions in `CORRECTNESS_REVIEW.md`). The two existing integration tests were executed (CORRECTNESS_REVIEW §9); statements in this document are source-based unless stated otherwise.

## 1. Baseline

| Item | Value |
|---|---|
| Git commit | `3e54822f49321c531a5cca6f91c100df17771e00` ("update contributing.md", 2026-11-30) |
| Branch | `main` (working tree clean at start of review) |
| Language | Go, `go 1.26.5` per `go.mod:3`; Dockerfile builds with `golang:1.26`, runs on `alpine:3.22` |
| Direct deps (`go.mod`) | `google/uuid v1.6.0`, `jackc/pgx/v5 v5.10.0`, `prometheus/client_golang v1.24.1`, `twmb/franz-go v1.21.6` |
| Other deps | `redis/go-redis/v9 v9.23.0` is imported directly (`internal/cache`, `internal/service`) but is marked `// indirect` in `go.mod` (hygiene only) |
| Infrastructure | PostgreSQL 16 (`postgres:16`), Redis 7 (`redis:7-alpine`, AOF on), Redpanda (`redpandadata/redpanda:latest`, unpinned, single node), optional Prometheus ServiceMonitor, Kubernetes manifests (`k8s/`) |
| Binaries | `cmd/api` (HTTP API **and** outbox publisher goroutine), `cmd/consumer` (Kafka consumer → ledger) |
| Size | ~1,740 lines of Go in 25 files (56 tracked files in total); 6 migrations; 1 Go test file (2 integration tests); 2 k6 scripts |
| Declared scope | README.md:9 — "a learning and reference project, not a production payment gateway". Roadmap (README.md:290-299) lists reliability, failure handling and concurrency tests as *future* work |

### Declared objectives vs. what the code models (README.md:63-75)

| README claim | Actually implemented? |
|---|---|
| Payment API | Yes — single endpoint `POST /payments` (`cmd/api/main.go:81`). No GET, no update, no refund/capture. |
| Idempotency incl. concurrent requests | Yes, DB-unique-key based (`migrations/000002`, `payment_service.go:104-192`). Payload is not compared (see CORRECTNESS F-04). |
| Transactional outbox | Yes (insert in same tx; poller publishes). |
| Event-driven processing via Redpanda | Yes, topic `payments.created` hard-coded in `worker/outbox_publisher.go:59`. |
| Consumer idempotency | Yes (`processed_events` + `payment_ledger`, one tx). |
| Redis "cache infrastructure" | Used only as an idempotency-key → payment-id read cache (`payment_service.go:72-102`). |
| Observability / resilience | Logging, Prometheus, request-id, recovery, readiness (`/ready` checks PostgreSQL only). `internal/metrics`, `internal/middleware`, `internal/logger` were **not** reviewed in depth. |
| Kubernetes | `k8s/` has API Deployment (3 replicas), Redis, ConfigMap, Service, ServiceMonitor. No consumer, PostgreSQL or Redpanda manifests (see F-09). |

### What financial operations does the project model?
Exactly one: *record that a payment of `amount` (BIGINT) in `currency` was created in status `PENDING`*, and *append one row to `payment_ledger` per `PaymentCreated` event*. There are **no accounts, balances, transfers, debits/credits or double-entry accounting**, and the README does not claim them. The payment status never changes after insertion (grep: `status` is only ever written as the literal `"PENDING"` at `payment_service.go:131`).

### Existing test coverage and execution requirements
- `internal/service/payment_service_test.go` — two integration tests (`TestCreatePayment_IdempotentConcurrency`, `TestCreatePayment_ConcurrentDifferentKeys`). They need a live, **already migrated** PostgreSQL (`PAYFLOW_TEST_DSN` or `postgres://postgres:postgres@localhost:5432/payflow`), and write into that DB (no cleanup/isolation).
- No unit tests for handlers, repositories, outbox publisher, consumer, cache, or ledger. No tests for Redis, Kafka, or failure paths.
- Execution requirements: Go ≥ 1.26.5, PostgreSQL with migrations 1–6 applied. Redis and Redpanda are *not* required by the existing tests (the cache is never attached in the test setup).
- **Executed in this review** in Docker (`golang:1.26` container + temporary `postgres:16-alpine` with migrations 1–6): both tests passed. Details in CORRECTNESS_REVIEW §9.

## 2. Repository structure

```
cmd/api/main.go          API wiring + outbox publisher goroutine + graceful shutdown
cmd/consumer/main.go     Kafka consumer loop (all logic inline in main)
internal/handlers/       POST /payments, /ready, error helper
internal/service/        PaymentService.CreatePayment (idempotency + outbox tx), integration tests
internal/repository/     payment, idempotency, outbox, ledger repositories (database/sql + pgx stdlib)
internal/worker/         OutboxPublisher (3 s ticker, batch 10)
internal/messaging/      franz-go producer, PaymentCreatedEvent DTO
internal/cache/          Redis idempotency-key cache (24 h TTL)
internal/{config,database,logger,metrics,middleware,model,server}/
migrations/              000001–000006 (golang-migrate)
deployments/docker/      docker-compose (postgres, redpanda, redis)
k8s/                     API Deployment ×3, Service, Redis, ConfigMap, ServiceMonitor
tests/load/              k6 scripts
```

## 3. Architecture overview

### Component diagram (derived from source)

```mermaid
flowchart LR
    Client([Client])

    subgraph API["cmd/api process (x3 replicas in k8s/deployment.yaml)"]
        H["handlers.CreatePayment<br/>validate amount>0, 3-letter uppercase currency,<br/>Idempotency-Key header required"]
        S["PaymentService.CreatePayment"]
        W["OutboxPublisher goroutine<br/>3s ticker, GetPending(10)<br/>no row locking"]
    end

    subgraph PG["PostgreSQL (authoritative)"]
        P[(payments)]
        I[(idempotency_keys<br/>PK = key)]
        O[(outbox_events<br/>published_at)]
        PE[(processed_events<br/>PK event_id TEXT)]
        L[(payment_ledger<br/>UNIQUE event_id)]
    end

    R[(Redis<br/>key→payment_id cache<br/>TTL 24h)]
    K[[Redpanda topic<br/>payments.created<br/>key = payment id<br/>header event_id]]

    subgraph CONS["cmd/consumer process (group payflow-consumer-group)"]
        C["poll → parse → LedgerRepository.ProcessPayment<br/>→ CommitRecords"]
    end

    Client -->|POST /payments| H --> S
    S <-->|"optional read/write (best effort)"| R
    S -->|"1 tx: payments + outbox_events + idempotency_keys"| PG
    W -->|"SELECT unpublished / UPDATE published_at"| O
    W -->|ProduceSync| K
    K --> C
    C -->|"1 tx: processed_events + payment_ledger"| PE
    C --> L
```

### Component responsibilities and whether each is essential

| Component | Purpose in current code | Essential? |
|---|---|---|
| PostgreSQL | Sole authority for payments, idempotency keys, outbox, processed-event registry, ledger. All consistency guarantees rely on its unique constraints and transactions. | **Essential** |
| Redis | Read-through-style cache of `idempotency key → payment_id` only (`cache/payment_cache.go`). Always revalidated against PostgreSQL by loading the payment (`payment_service.go:80-90`). Failure falls back to PG (`:97-101`). | **Not essential** (pure optimization; code comment at `:72` says so) |
| Redpanda/Kafka | Transport between outbox and consumer; the only link between "payment created" and "ledger entry". | Essential for the ledger side; not for payment acceptance |
| Outbox publisher | Reliable-ish relay from `outbox_events` to Kafka; lives inside the API process. | Essential for event delivery |
| Consumer | Creates the ledger row and registers event as processed. | Essential for ledger |
| Prometheus/Grafana/ServiceMonitor | Observability only. | Not essential |
| Kubernetes | Optional deployment target; not needed for functionality. | Not essential |

### Authoritative sources of financial state
- Payment existence/amount/currency/status: `payments` (PostgreSQL).
- Idempotency mapping: `idempotency_keys` (PostgreSQL). Redis is a derived copy.
- "Event was published": `outbox_events.published_at` (advisory — publication can happen without it being set).
- "Event was applied": `processed_events` + `payment_ledger` (PostgreSQL, same transaction).
- Kafka is a transport, not a source of truth (topic retention/config are default and not managed by the repo).

## 4. Payment request lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant H as Handler (handlers/payment.go)
    participant S as PaymentService
    participant R as Redis
    participant DB as PostgreSQL
    participant W as OutboxPublisher (API process)
    participant K as Redpanda payments.created
    participant Q as Consumer (cmd/consumer)

    C->>H: POST /payments {amount,currency} + Idempotency-Key
    H->>H: validate (key present, amount>0, 3-letter UPPERCASE currency)
    H->>S: CreatePayment(amount, currency, key)
    S->>R: GET payflow:idempotency:<key> (500 ms timeouts)
    alt cache hit
        S->>DB: BEGIN; SELECT payment by id; ROLLBACK
        S-->>H: existing payment (payload NOT compared)
    else miss / Redis error / stale
        S->>DB: BEGIN
        S->>DB: SELECT payment_id FROM idempotency_keys WHERE key
        alt key exists
            S->>DB: SELECT payment; (tx rolled back by defer)
            S->>R: SET key→id
            S-->>H: existing payment (payload NOT compared)
        else key absent
            S->>DB: INSERT payments (status PENDING)
            S->>DB: INSERT outbox_events (PaymentCreated, payload = JSON(payment))
            S->>DB: INSERT idempotency_keys
            alt unique violation 23505 (concurrent winner committed)
                S->>DB: ROLLBACK, new tx: SELECT existing payment
                S-->>H: winner's payment
            else ok
                S->>DB: COMMIT
                S->>R: SET key→id (best effort)
                S-->>H: new payment
            end
        end
    end
    H-->>C: 201 Created + payment JSON (always 201, also for replays)

    loop every 3 s (each API replica)
        W->>DB: SELECT ... WHERE published_at IS NULL ORDER BY created_at LIMIT 10 (no lock)
        W->>K: ProduceSync(key=payment id, header event_id, value=payload)
        W->>DB: UPDATE outbox_events SET published_at=NOW() WHERE id
    end

    K->>Q: poll (consumer group, autocommit still enabled)
    Q->>DB: BEGIN; INSERT processed_events ON CONFLICT DO NOTHING
    alt 0 rows (duplicate)
        Q->>DB: COMMIT (no business effect)
    else 1 row
        Q->>DB: INSERT payment_ledger; COMMIT
    end
    Q->>K: CommitRecords(record)
```

Source references: handler `internal/handlers/payment.go:32-73`; service `internal/service/payment_service.go:66-202`; publisher `internal/worker/outbox_publisher.go:46-86`; ledger tx `internal/repository/ledger_repository.go:47-111`; consumer `cmd/consumer/main.go:62-216`.

## 5. Payment state transitions

```mermaid
stateDiagram-v2
    [*] --> PENDING: CreatePayment (payment_service.go:131)
    PENDING --> PENDING: no code path changes status
```

Only the literal `"PENDING"` exists. There is no state machine, no `status` CHECK constraint (`migrations/000001`), no code that reads the ledger back into the payment, and no handler for other transitions. **INTENTIONAL SIMPLIFICATION** (project is at the "created" stage; roadmap does not promise a lifecycle yet).

## 6. Transaction boundaries

| # | Boundary | Statements inside | Notes |
|---|---|---|---|
| T1 | API create (`payment_service.go:104-196`) | `SELECT idempotency_keys`, `INSERT payments`, `INSERT outbox_events`, `INSERT idempotency_keys`, `COMMIT`. Default isolation (READ COMMITTED, PostgreSQL default; not overridden). | Payment, outbox event and idempotency key commit atomically. |
| T2 | Duplicate-key recovery (`:160-189`) | Rollback T1, new tx `SELECT idempotency_keys`, `SELECT payments`. | Safe: a unique-violation insert only returns after the competing transaction has committed or aborted. |
| T3 | Cache-hit read (`:80-86`) | `SELECT payments`, rollback. | Read only. |
| T4 | Outbox read (`outbox_repository.go:38-70`) | `SELECT` on `r.db` — **no transaction, no lock**. | Not part of any tx with publish or mark. |
| T5 | Outbox mark (`:72-80`) | Single `UPDATE` autocommit. | Separate from Kafka publish → at-least-once. |
| T6 | Consumer apply (`ledger_repository.go:52-110`) | `INSERT processed_events … ON CONFLICT DO NOTHING`, `INSERT payment_ledger`, `COMMIT`. | Business effect + dedup marker atomic. |
| — | Kafka offset commit | `client.CommitRecords` after T6 (`cmd/consumer/main.go:193`) plus franz-go **default auto-commit** (not disabled). | Not atomic with T6 (inherent). |

## 7. Data model

| Table | Columns / constraints (from migrations) |
|---|---|
| `payments` | `id UUID PK`, `amount BIGINT NOT NULL`, `currency VARCHAR(3) NOT NULL`, `status VARCHAR(32) NOT NULL`, `created_at TIMESTAMPTZ DEFAULT NOW()`. No CHECK on amount/currency/status. |
| `idempotency_keys` | `idempotency_key VARCHAR(255) PK`, `payment_id UUID NOT NULL FK payments(id)`, `created_at`. No request hash/payload, no client scope, no expiry. |
| `outbox_events` | `id UUID PK`, `event_type`, `aggregate_id UUID`, `payload JSONB`, `created_at`, `published_at NULL`. No index on `published_at`, no uniqueness on (`aggregate_id`,`event_type`), no cleanup. |
| `processed_events` | `event_id TEXT PK` (changed from UUID by migration 000006), `processed_at`. |
| `payment_ledger` | `id UUID PK`, `event_id UUID NOT NULL UNIQUE`, `payment_id UUID NOT NULL` (no FK), `amount BIGINT`, `currency VARCHAR(3)`, `created_at`; index on `payment_id`. Single-entry record per event; no direction (debit/credit), no account, no balance. |

Money is represented as a `BIGINT` count of minor units (`model.Payment.Amount int64`); the code does not document or enforce a per-currency exponent (INTENTIONAL SIMPLIFICATION). Currency is any 3 uppercase-character string (`handlers/payment.go:21-27`), not validated against ISO 4217 (only length and case are checked, so e.g. `"123"` or `"ZZZ"` pass).

## 8. Event publication and consumption

- **Publication:** polling outbox publisher, 3 s tick, batch 10, sequential `ProduceSync`, mark published after success; any failure `continue`s to the next event (`outbox_publisher.go:46-86`). Producer is franz-go defaults (idempotent producer, acks=all, unlimited retries, no delivery timeout; verified in `franz-go@v1.21.6/pkg/kgo/config.go` doc for `RecordRetries`/`RecordDeliveryTimeout`) — `kafka_producer.go:13-22`.
- **Kafka record:** key = payment id (`outbox_publisher.go:63`), header `event_id` = outbox event id, value = JSON of `model.Payment` (field names `ID`, `Amount`, `Currency`, `Status`, `CreatedAt`; no struct tags).
- **Consumption:** consumer group `payflow-consumer-group`, topic `payments.created`, offsets handled by both explicit `CommitRecords` and franz-go's default autocommit (5 s interval, `config.go:704`; only `DisableAutoCommit()` turns it off, `config.go:2196`, which the consumer does not use).

## 9. Infrastructure dependencies and startup behavior

| Dependency | At startup | At runtime |
|---|---|---|
| PostgreSQL | API and consumer: `database.Init` pings (5 s) and exit(1) on failure (`cmd/api/main.go:35-40`, `cmd/consumer/main.go:32-37`). | Pool of 25 conns. `/ready` pings PG only (`handlers/ready.go`). |
| Redis | Client creation never fails; no startup ping. | 500 ms dial/read/write timeouts (`cache/payment_cache.go:17-22`). |
| Redpanda | `kgo.NewClient` does not require a live broker. API HTTP server starts **before** producer creation (`cmd/api/main.go:88-108`). | Not part of `/ready`. |
| Kubernetes | `k8s/configmap.yaml` provides `DATABASE_URL` and `REDIS_ADDR` only — **no `KAFKA_BROKERS`** (defaults to `localhost:9092` in `config/config.go:30-32`), no consumer Deployment, and the Dockerfile builds only `./cmd/api`. | 3 API replicas ⇒ 3 concurrent outbox publishers. |

## 10. Items not reviewed in depth
`internal/metrics`, `internal/middleware/*`, `internal/logger`, `k8s/service.yaml`, `k8s/payflow-servicemonitor.yaml`, `tests/load/payment-load.js`, `.github/*`, `CONTRIBUTING.md`, `*.down.sql`. These are outside the correctness questions of this phase.
