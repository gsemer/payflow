# PayFlow — Correctness Review (Phase 1)

Commit `3e54822f49321c531a5cca6f91c100df17771e00` (`main`). Review type: source-level analysis plus execution of the two existing integration tests (§9). **No fault injection or load testing was performed.** Only the narrow claims listed in §9 are TEST VERIFIED.

## Evidence classes

| Class | Meaning |
|---|---|
| SOURCE VERIFIED | Directly supported by the implementation (and, where noted, by dependency source in the local module cache). |
| TEST VERIFIED | Demonstrated by an executed test (only the DB-level concurrency claims in F-05/F-06/F-08, see §9). |
| DEFECT CANDIDATE | Plausible defect needing experimental confirmation. |
| ARCHITECTURAL LIMITATION | Inherent or documented design constraint. |
| INTENTIONAL SIMPLIFICATION | Acceptable within the declared educational scope (README.md:9). |
| UNVERIFIED | Insufficient evidence. |

## 1. Summary assessment

PayFlow's *write path* is sound for what it models. Payment, outbox event and idempotency key are committed in one PostgreSQL transaction. A primary-key conflict arbitrates concurrent requests. The consumer's dedup marker and ledger insert are also one transaction. The weakest area is the **consumer's offset handling and failure handling**, which does not match the intent stated in its own comments. Next is the **idempotency contract**, which ignores the request payload. Several README statements ("avoid duplicate ledger processing", "idempotency… including concurrent requests") hold for duplicates but say nothing about *lost* events.

What the project actually models: creating a `PENDING` payment record and appending one single-entry ledger row per `PaymentCreated` event. There are no balances, transfers, or double-entry accounting, and none are claimed (ARCHITECTURE.md §1).

## 2. Findings

Each finding lists: classification, location, execution path, expected vs. observed/inferred behavior, impact.

### F-01 — Consumer can advance the committed offset past an event that failed to process
- **Class:** SOURCE VERIFIED (mechanism); end-to-end loss is covered by F-02 / experiment E1.
- **Location:** `cmd/consumer/main.go:84-214` (callback passed to `fetches.EachRecord`), failure `return`s at `:113`, `:130`, `:145`, `:184`; commit at `:193`.
- **Path:** record N fails (e.g. `ProcessPayment` returns a DB error) → callback `return`s → `EachRecord` continues with record N+1 on the same partition → N+1 succeeds → `client.CommitRecords(ctx, N+1)` commits offset `N+2` (`kgo` commits `Offset+1`; `consumer_group.go:3073`).
- **Expected:** a failed record is retried before any later record on its partition is committed (the comments say "Do NOT commit the Kafka offset… Kafka will deliver the event again", `:180-183`).
- **Observed/inferred:** the "return" skips only that record; Kafka will not redeliver it unless the consumer restarts *and* no later offset has been committed. The comments describe behavior the code does not guarantee.
- **Impact:** a transient PostgreSQL error on one event can permanently drop its ledger entry (payment exists, no ledger row). No retry loop, backoff or dead-letter path exists.

### F-02 — Kafka auto-commit is left enabled
- **Class:** DEFECT CANDIDATE (library defaults verified in source; runtime effect not executed).
- **Location:** consumer client creation `cmd/consumer/main.go:43-53` (no `kgo.DisableAutoCommit()`); franz-go v1.21.6 `pkg/kgo/config.go:704` (`autocommitInterval: 5s`) and `:2175-2198`.
- **Path:** every `PollFetches` call lets the library commit offsets of previously polled records on a 5 s timer (non-greedy mode commits what was polled before the current poll), independent of whether the application processed them successfully.
- **Expected:** offsets committed only after PostgreSQL commit.
- **Inferred:** records skipped via `return` (incl. missing header `:102-114`, bad JSON `:122-131`, invalid UUID `:137-146`, DB failure `:172-185`) are eventually committed by auto-commit. Also, when a fetch contains any error (`:72-82`) the loop does `continue` without processing *any* records from that fetch; those records were already returned by `PollFetches` and are then eligible for auto-commit.
- **Impact:** at-least-once delivery degrades to "at-most-once for failed records". Needs experiment E2 to confirm exact timing.

### F-03 — No dead-letter / poison-event handling; malformed or permanently failing events are silently dropped (effectively)
- **Class:** SOURCE VERIFIED.
- **Location:** `cmd/consumer/main.go:102-146`; `migrations/000005` (`event_id UUID`) vs `000006` (`processed_events.event_id TEXT`).
- **Path:** a record with non-UUID `event_id` header claims `processed_events` (TEXT accepts it) and then fails at the `payment_ledger.event_id` UUID insert (`ledger_repository.go:88-103`) → tx rolls back → error → record skipped (F-01/F-02). A malformed payload only logs.
- **Impact:** poison events are neither retried deterministically nor parked; no alert except a log line. For the current producer (always UUID event ids, well-formed JSON) this is latent.
- **Note:** the message says "Don't commit this record" for these cases (`:110`, `:129`) — same gap as F-01/F-02.

### F-04 — Same idempotency key with a different payload returns the original payment (no conflict detection)
- **Class:** SOURCE VERIFIED.
- **Location:** `payment_service.go:79-90` (cache hit), `:110-125` (DB hit), `:168-188` (race loser); `migrations/000002` stores only `payment_id`.
- **Path:** request 1 `{100, USD, key K}` creates payment P. Request 2 `{999, EUR, key K}` returns P with status 201 (`handlers/payment.go:70-72`), amount 100/USD.
- **Expected (common idempotency contract):** reject (409/422) or at least signal a mismatch.
- **Observed/inferred:** silently returns different data than requested. The caller believes a 999 EUR payment exists.
- **Impact:** client bugs/key collisions are masked. Not claimed by the README, so the project is internally consistent, but the gap matters for the stated "idempotency" objective. Keys are also global (not scoped per client/tenant) — INTENTIONAL SIMPLIFICATION (no auth in the project).

### F-05 — Concurrent identical-key requests: correct outcome
- **Class:** SOURCE VERIFIED (positive).
- **Location:** `payment_service.go:104-192`, `migrations/000002` (`PRIMARY KEY (idempotency_key)`).
- **Reasoning:** all racers can pass the existence check (`:110`, no lock) and insert payment+outbox rows, but only one `INSERT idempotency_keys` can commit. PostgreSQL makes the second inserter wait on the first's transaction, then raises `23505` only after the winner committed/aborted. The loser rolls back its payment+outbox inserts (`:160`) and reads the winner (`:162-188`). Result: exactly one payment and one outbox row per key. The deferred `tx.Rollback()` after explicit rollback is a harmless `ErrTxDone`.
- **Caveats:** wasted insert work for losers; errors other than `23505` (e.g. serialization, connection loss) return a 500 (`handlers/payment.go:65-68`), where the client retry is safe.
- **Test support:** `TestCreatePayment_IdempotentConcurrency` was executed and passed (100 concurrent same-key calls → 1 payment ID, 1 `payments` row, 1 `outbox_events` row). The **DB-level outcome is TEST VERIFIED** for same-payload requests with Redis disabled. This does not verify different payloads, the Redis path, or HTTP behavior.

### F-06 — Atomicity of idempotency registration, payment creation and outbox insertion
- **Class:** SOURCE VERIFIED (positive).
- **Location:** `payment_service.go:134-196` (`CreateTx` ×3 on one `tx`, single `Commit`).
- **Consequence:** crash before commit leaves no trace; crash after commit but before HTTP response is recovered by client retry with the same key (returns the stored payment) — covers "lost HTTP response". Redis write happens after commit and is best-effort (`:198-199`), so a crash between them only loses a cache entry.

### F-07 — Response inconsistency: `CreatedAt` is zero on first response and in the Kafka payload
- **Class:** SOURCE VERIFIED.
- **Location:** `payment_service.go:127-132` (no `CreatedAt` set), `payment_repository.go:22-37` (no `RETURNING created_at`), `:138` (payload marshalled from the in-memory struct), `handlers/payment.go:72`.
- **Observed/inferred:** first 201 response and the `PaymentCreated` payload carry `"CreatedAt":"0001-01-01T00:00:00Z"`; replays load the DB value. The `CreatedAt` field in the event is therefore unusable by consumers (the consumer ignores it).
- **Impact:** low (data contract bug, not a financial effect).

### F-08 — Outbox atomicity with payment creation: correct
- **Class:** SOURCE VERIFIED (positive). Same tx as F-06; there is no path that inserts a payment without an outbox row, or vice versa.
- **Limit:** `outbox_events` has no uniqueness on (`aggregate_id`, `event_type`); uniqueness of the event per payment relies on the single code path, not the schema.

### F-09 — Kubernetes manifests cannot deliver events as written
- **Class:** DEFECT CANDIDATE (static evidence strong; not executed — Kubernetes was out of scope).
- **Location:** `k8s/configmap.yaml:7-8` (no `KAFKA_BROKERS`), `config/config.go:30-32` (default `localhost:9092`), `Dockerfile` (builds `./cmd/api` only), `k8s/` (no consumer or broker manifests).
- **Inferred:** in a pod, the outbox publisher would dial `localhost:9092`, and no consumer image/Deployment exists. Docker Compose + `go run` is the only complete path. Compare with README.md:74 ("Kubernetes deployment configuration").
- **Impact:** operational/documentation gap for the K8s path; no effect on the Compose/local path.

### F-10 — Multiple concurrent outbox publishers produce duplicate Kafka records
- **Class:** SOURCE VERIFIED.
- **Location:** `outbox_repository.go:38-45` (plain `SELECT … LIMIT`, no `FOR UPDATE SKIP LOCKED`, not in a tx), `worker/outbox_publisher.go:46-86`; `k8s/deployment.yaml:8` (`replicas: 3`, each runs a publisher: `cmd/api/main.go:110-115`).
- **Path:** two replicas poll in the same 3 s window, get the same ≤10 rows, both `ProduceSync`, both mark published.
- **Expected:** either single publisher or row claiming; **inferred:** duplicates are possible and common under multiple replicas.
- **Impact:** duplicates are absorbed by consumer dedup (F-14), so no duplicate ledger effects, but they inflate load and make "exactly one event per payment" untrue on the topic. ARCHITECTURAL LIMITATION of the polling relay as built.

### F-11 — Crash after publish, before `MarkPublished` ⇒ re-publish (at-least-once)
- **Class:** ARCHITECTURAL LIMITATION (inherent to non-transactional publish; mitigated by event_id dedup).
- **Location:** `outbox_publisher.go:61-84`. `MarkPublished` failure is only logged, the row stays pending and is re-sent on the next tick with the same `event_id` header.
- **Impact:** duplicates only; no loss. Never publishes *before* the DB row exists (outbox rows are written in T1).

### F-12 — Outbox ordering is not guaranteed
- **Class:** SOURCE VERIFIED (mechanism); impact low today.
- **Location:** `outbox_repository.go:38-45` (`ORDER BY created_at`, no tie-breaker; `created_at` is `NOW()` = transaction start time, so commit order ≠ `created_at` order), `outbox_publisher.go:75` (`continue` on failure lets later rows be published first), `kafka_producer.go:26-28` (key = payment id gives per-payment partition ordering only for records that are produced in order).
- **Impact:** only one event type exists and one event per payment, so per-payment ordering is vacuous. Cross-payment ordering is not claimed. Would matter once payments get more events (state transitions).

### F-13 — Publisher stalls while the broker is unreachable; unbounded blocking
- **Class:** DEFECT CANDIDATE.
- **Location:** `kafka_producer.go:13-22,55` (defaults: unlimited `RecordRetries`, no `RecordDeliveryTimeout`; `kgo/config.go:1340-1361,1420-1445`), `outbox_publisher.go:61` (context is the process shutdown ctx, no per-call timeout).
- **Inferred:** with Redpanda down, the first `ProduceSync` blocks until the broker returns or the process receives SIGTERM; the loop makes no progress and the 3 s ticker ticks are dropped. Payment acceptance is unaffected (outbox rows accumulate). `UnknownTopicRetries` default (4) means a missing topic produces errors rather than blocking (`config.go:1363-1378`). Requires experiment E6 for actual behavior and shutdown latency.

### F-14 — Consumer duplicate handling and business/dedup atomicity: correct
- **Class:** SOURCE VERIFIED (positive).
- **Location:** `ledger_repository.go:47-111`.
- **Reasoning:** `INSERT … ON CONFLICT DO NOTHING` on the `processed_events` PK; concurrent duplicates block on the first tx and then see `rowsAffected == 0`; the ledger insert is in the same tx; any error rolls back both. `payment_ledger.event_id UNIQUE` is a second backstop. Crash before DB commit: nothing persisted, redelivery re-applies. Crash after DB commit before offset commit: redelivery hits the dedup branch.
- **Limit:** the guarantee holds *per event_id*. The ledger has no `UNIQUE(payment_id)` and no FK to `payments`, so two distinct events for one payment would produce two ledger rows (latent; the producer emits one event per payment, F-08).

### F-15 — Consumer trusts event payload; no validation or cross-check against `payments`
- **Class:** SOURCE VERIFIED.
- **Location:** `cmd/consumer/main.go:164-170`, `ledger_repository.go:88-103`.
- **Observed:** amount and currency come from the Kafka payload; there is no check that the payment exists, that amount > 0, or that currency is valid (no DB CHECK constraints in `migrations/000001`/`000005`). Currency string longer than 3 chars fails at `VARCHAR(3)` → F-03.
- **Impact:** low today (producer is trusted). INTENTIONAL SIMPLIFICATION for a single-producer educational system.

### F-16 — Payment status model and transitions
- **Class:** INTENTIONAL SIMPLIFICATION.
- **Evidence:** only `"PENDING"` is ever written (`payment_service.go:131`); no state machine, no status CHECK, nothing consumes ledger results back into `payments`. "Payment state transition validation" therefore has nothing to validate (ARCHITECTURE.md §5).

### F-17 — Ledger semantics and double-entry
- **Class:** INTENTIONAL SIMPLIFICATION.
- **Evidence:** `migrations/000005`, `ledger_repository.go`. One row per event: `(event_id, payment_id, amount, currency)`. No account, direction, balance, or entry pairing. The README never claims double-entry. The ledger is best described as an **append-only event projection**, not accounting. There is no balance invariant to check.

### F-18 — Monetary representation and currency handling
- **Class:** SOURCE VERIFIED (positive for precision), INTENTIONAL SIMPLIFICATION for the rest.
- **Evidence:** `BIGINT`/`int64` end to end — no floating point. Missing: per-currency minor-unit definition (`handlers/payment.go:11-14` only documents `amount` as int64), ISO-4217 whitelist (length-3 uppercase only, `:21-27`), DB CHECK constraints, overflow or max-amount policy. JSON decoding accepts unknown fields and no body size limit (`:48`).

### F-19 — Reconciliation capabilities
- **Class:** ARCHITECTURAL LIMITATION.
- **Evidence:** none implemented. Manual SQL could compare `payments`, `outbox_events.published_at`, `processed_events`, `payment_ledger` (every payment should have one outbox row and, eventually, one ledger row), but there is no job, endpoint, metric or repair tool. A payment lost by F-01/F-02 would not be detected.

### F-20 — Redis behavior (unavailable / stale)
- **Class:** SOURCE VERIFIED.
- **Location:** `payment_service.go:72-102`, `cache/payment_cache.go:10-25`.
- **Observed:** Redis is advisory. A hit is revalidated by loading the payment from PostgreSQL; `sql.ErrNoRows` (stale) falls through to the idempotency table (`:92-96`); other Redis errors (except `redis.Nil`) are logged and ignored (`:97-101`). `SetPaymentID` failures are logged only (`:59-63`). Costs: with Redis down every request pays up to ~500 ms dial timeout on the read and again on the write. Because payments are never deleted, a "stale" mapping is only possible after manual data loss. A cache hit also bypasses payload comparison (F-04). Redis never causes a wrong payment to be returned unless the cached ID points at another real payment (only possible by external key tampering or a key-prefix collision; UNVERIFIED in practice).
- **K8s:** `k8s/redis.yaml` uses `allkeys-lru` (evictions harmless for correctness).

### F-21 — PostgreSQL unavailability
- **Class:** SOURCE VERIFIED.
- **Observed:** startup fails fast (`database.Init` ping, 5 s). During runtime, `CreatePayment` errors → HTTP 500 for *all* error kinds (`handlers/payment.go:65-68`), including client cancellation and DB outage; no 503/retry hints. Publisher logs and retries next tick (`outbox_publisher.go:47-51`). Consumer logs `ProcessPayment` errors and skips (F-01/F-02). `/ready` pings PG (2 s timeout) so Kubernetes would eventually mark pods unready.

### F-22 — API handler/edge behaviors
- **Class:** SOURCE VERIFIED, minor.
- Replays return `201 Created`, indistinguishable from first creation (`handlers/payment.go:70-72`).
- `Idempotency-Key` > 255 chars hits `VARCHAR(255)` at insert → 500 instead of 400 (**DEFECT CANDIDATE**, minor; no length validation at `handlers/payment.go:40-44`).
- Idempotency keys and outbox rows are never expired/cleaned; no `published_at` index (growth/perf, INTENTIONAL SIMPLIFICATION).
- `/ready` does not check Redis or Kafka (acceptable because neither blocks payment acceptance; Kafka outage only delays events).

### F-23 — Shutdown behavior
- **Class:** SOURCE VERIFIED, minor.
- **Location:** `cmd/api/main.go:95-131`. The publisher shares the signal context; shutdown doesn't wait for the publisher goroutine, so an in-flight publish may be cancelled between produce and mark (→ F-11 duplicate). HTTP server is started before the producer is created; failure of `NewKafkaProducer` calls `log.Fatalf` after the server is already serving (`:102-107`).

### F-24 — Documentation/hygiene drift
- **Class:** SOURCE VERIFIED, informational. README project structure says `internal/handler/` (actual: `internal/handlers/`, `README.md:261`); README calls Redis "Cache infrastructure" without stating its idempotency role; `go-redis` is `// indirect` in `go.mod` despite direct use; Redpanda image tag `latest` is unpinned (`docker-compose.yml:15`).

## 3. Idempotency and delivery semantics

| Property | Assessment | Basis |
|---|---|---|
| API: concurrent same key | Exactly one payment/outbox row | F-05 (SOURCE VERIFIED; TEST VERIFIED for same payload, cache disabled) |
| API: same key, different payload | Original returned, mismatch ignored | F-04 |
| API: lost response / client retry | Safe: replay returns stored payment (201) | F-06 |
| API → outbox | Atomic, exactly once per payment | F-06/F-08 |
| Outbox → Kafka | **At-least-once** (duplicates possible, loss not possible from the publisher itself) | F-10/F-11 |
| Kafka ordering | Per-key ordering only if produced in order; not guaranteed by relay | F-12 |
| Kafka → ledger (business effect) | **Effectively-once for delivered events** (dedup by event_id in same tx) | F-14 |
| Kafka → ledger (delivery) | **Not at-least-once as implemented**: failed records can be skipped/committed | F-01/F-02 (DEFECT CANDIDATE for loss) |
| End-to-end | Duplicate-safe, but **not loss-safe** on the consumer side | — |

## 4. Failure scenario matrix (source-level; nothing injected)

| Scenario | Expected | Inferred behavior | Class |
|---|---|---|---|
| PostgreSQL unavailable at API start | Fail fast | `os.Exit(1)` (`cmd/api/main.go:35-40`) | SOURCE VERIFIED |
| PostgreSQL unavailable during create | Error, no partial state | 500; tx not committed; retry safe | SOURCE VERIFIED |
| PostgreSQL unavailable for consumer | Retry event later | Error logged, record skipped, offset may advance (F-01/F-02) | SOURCE VERIFIED / DEFECT CANDIDATE |
| PostgreSQL unavailable for publisher | Retry next tick | Logged; next tick retries | SOURCE VERIFIED |
| Redis unavailable | Fall back to PG | Works; adds ≤~500 ms per Redis op | SOURCE VERIFIED |
| Redis stale/flushed | Correct result via PG | Handled (`:92-96`); flush = cache miss | SOURCE VERIFIED |
| Broker unavailable (API) | Accept payments, queue events | Accepts (outbox); publisher blocks (F-13) | SOURCE VERIFIED / DEFECT CANDIDATE |
| Broker unavailable (consumer) | Wait and resume | franz-go fetch errors logged, loop `continue` | UNVERIFIED (library backoff not exercised) |
| API crash before commit | No trace | Tx rolled back by PG | SOURCE VERIFIED |
| API crash after commit, before response | Retry returns same payment | Yes (F-06) | SOURCE VERIFIED |
| API crash after Kafka produce, before mark | Event republished | Duplicate; consumer dedup | SOURCE VERIFIED |
| Multiple API replicas | One logical publisher | N publishers → duplicates (F-10) | SOURCE VERIFIED |
| Consumer crash before DB commit | Event reprocessed | Redelivered only if offset not yet committed (F-02) | DEFECT CANDIDATE |
| Consumer crash after DB commit, before offset commit | Dedup on redelivery | Duplicate branch (`ledger_repository.go:83-85`) | SOURCE VERIFIED |
| Service restart mid-work | Resume pending work | Outbox pending rows resumed; consumer resumes from committed offset | SOURCE VERIFIED |
| Poison / malformed event | Park in DLQ, alert | Logged then skipped (F-03) | SOURCE VERIFIED |
| Out-of-order events | Handled | Single event type; not applicable | INTENTIONAL SIMPLIFICATION |

## 5. Architectural limitations (summary)
- Polling outbox relay inside the API process, no claim/locking (F-10); at-least-once (F-11).
- No consumer-side retry/DLQ infrastructure (F-03).
- No reconciliation (F-19).
- No payment lifecycle beyond `PENDING` (F-16).
- Kafka offset commit cannot be atomic with PostgreSQL (inherent); correctness depends on dedup, which is correctly implemented (F-14).

## 6. Intentional simplifications (acceptable within scope)
Single-entry "ledger" without accounts (F-17); no authentication or key scoping (F-04); no key/outbox retention; hard-coded topic and `PaymentCreated`→`payments.created` mapping; trusted producer (F-15); plain SQL credentials in `.env.example`/ConfigMap; no migration runner in compose; Redis cache only.

## 7. Findings by evidence classification

| Class | Findings |
|---|---|
| SOURCE VERIFIED | F-01, F-03, F-04, F-05, F-06, F-07, F-08, F-10, F-12, F-14, F-15, F-18, F-20, F-21, F-22, F-23, F-24 |
| TEST VERIFIED | Narrow subset of F-05/F-06/F-08 only: concurrent same-key and 10-key concurrent calls produced exactly one payment, one idempotency row and one outbox row per key (Redis disabled, PostgreSQL 16, default READ COMMITTED). Nothing else. |
| DEFECT CANDIDATE | F-02, F-09, F-13, plus the F-22 key-length point |
| ARCHITECTURAL LIMITATION | F-11, F-19 |
| INTENTIONAL SIMPLIFICATION | F-16, F-17 (and parts of F-15, F-18, F-22) |
| UNVERIFIED | broker-down consumer behavior; Redis key-tampering scenario |

## 8. Existing test assessment

`internal/service/payment_service_test.go` — what each test **actually** asserts:

| Test | Validates | Does not validate |
|---|---|---|
| `TestCreatePayment_IdempotentConcurrency` (`:54-160`) | 100 goroutines, one key → all return the same payment ID; exactly 1 `payments` row and 1 `outbox_events` row for that ID. | Different payloads; HTTP layer; Redis path (cache never set, `setupTestService` `:17-52`); the `23505` branch specifically; `idempotency_keys` row count; payload content; crash behavior. (The second `for id := range results` loop at `:111-113` is dead code — the channel was already drained.) |
| `TestCreatePayment_ConcurrentDifferentKeys` (`:162-285`) | 100 workers over 10 keys → one payment per key, 1 idempotency row, 1 payment row, 1 outbox row per key. | Same as above. |

Not covered at all: handler validation, outbox publisher and `MarkPublished`, Kafka producer/consumer, `LedgerRepository.ProcessPayment` (duplicate/concurrent events, rollback), consumer commit behavior, Redis fallback, any failure scenario, state transitions. Tests share a developer database and don't clean up, and run against whatever `localhost:5432/payflow` contains. A pass supports only F-05/F-06's DB-level claims; it says nothing about F-01…F-04 or any delivery property.

## 9. Existing test execution results

| Item | Result |
|---|---|
| Environment | No Go toolchain on the host `PATH` and no `golang-migrate`. Used Docker: `docker pull golang:1.26` (go1.26.11 linux/amd64), a temporary `postgres:16-alpine` container (`payflow-review-pg`, host port 55432), migrations `000001`–`000006` `*.up.sql` applied with `psql` (5 tables created). Source tree mounted read-only; no application files were modified; the Postgres container was stopped (auto-removed) afterwards. Redis and Redpanda were **not** started (not needed by the tests). |
| Command executed | `docker run --rm -v "$PWD":/src:ro -w /src -e GOCACHE=/tmp/gocache -e GOPATH=/tmp/gopath -e PAYFLOW_TEST_DSN='postgres://postgres:postgres@host.docker.internal:55432/payflow?sslmode=disable' golang:1.26 sh -c 'go test -count=1 -v ./...'` |
| Passed | 2: `TestCreatePayment_IdempotentConcurrency` (0.24 s), `TestCreatePayment_ConcurrentDifferentKeys` (0.30 s). |
| Failed / skipped | 0 / 0. The other 14 packages report "no test files". |
| Execution time | Package time 0.554 s; ~52 s wall-clock including module download in the container. (A first attempt with `-mod=mod` on the read-only mount failed because of my flag, not the project; it was rerun without it.) |
| Post-run DB state | 11 payments, 11 idempotency keys, 11 outbox events (all `published_at IS NULL`), 0 ledger rows — consistent with 1 + 10 keys, 1:1:1. Publisher/consumer were not running, so 0 ledger rows is expected. |
| What this shows / does not show | Shows DB-level same-payload concurrency correctness (F-05, F-06, F-08) with Redis disabled. Does **not** exercise Redis, HTTP, different payloads, the outbox publisher, Kafka, the consumer, the ledger, or any failure scenario. |
| Environmental blockers | None for the existing tests once Docker was used. Redis/Redpanda-dependent behavior (F-01…F-03, F-10…F-13) has no existing tests and fault injection was out of scope. |
| Static-only checks done | Read franz-go v1.21.6 sources from the module cache to confirm defaults (auto-commit, retries) — **not** an execution of PayFlow code. |

## 10. Unresolved questions
1. Does franz-go auto-commit really commit the offsets of skipped records in this consumer (timing under F-02)? → E1/E2.
2. How long does the publisher stall and how long does shutdown take with the broker down (F-13)? → E6.
3. Is the Kubernetes path intended to be complete (F-09)? Needs author intent; no experiment needed beyond a static config check.
4. Are the metrics/middleware packages free of side effects relevant to correctness? Not reviewed.
