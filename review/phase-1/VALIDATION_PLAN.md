# PayFlow — Validation Plan (Phase 1 output)

Ten targeted experiments for the most important unresolved correctness questions found in `CORRECTNESS_REVIEW.md`. **None of them has been implemented or executed.** They need explicit approval before Phase 2. Finding IDs (F-xx) refer to `CORRECTNESS_REVIEW.md`.

Common setup (for experiments that need it): Docker Compose from `deployments/docker/docker-compose.yml` (PostgreSQL 16, Redis 7, Redpanda), migrations 1–6, freshly created database per experiment, API + consumer built from commit `3e54822`. Complexity scale: S ≈ <2 h, M ≈ half a day, L ≈ 1+ day.

Priority summary

| # | Title | Finding(s) | Priority | Complexity |
|---|---|---|---|---|
| E1 | Failed record followed by a successful one on the same partition | F-01 | P0 | M |
| E2 | Auto-commit commits unprocessed/failed records | F-02, F-03 | P0 | M |
| E3 | Same idempotency key, different payload | F-04 | P0 | S |
| E4 | Three concurrent outbox publishers | F-10 | P1 | M |
| E5 | Crash between Kafka publish and `MarkPublished` | F-11 | P1 | M |
| E6 | Broker outage: publisher stall, shutdown latency, recovery | F-13 | P1 | M |
| E7 | Consumer crash at each commit boundary | F-14, F-02 | P1 | L |
| E8 | PostgreSQL interruption during API creation | F-06, F-21 | P2 | M |
| E9 | Redis down / flushed / stale mapping | F-20 | P2 | S |
| E10 | End-to-end reconciliation soak | F-19 + all | P2 | M |

---

## E1 — Failed record followed by a successful one on the same partition
- **Hypothesis:** When `ProcessPayment` fails for record N and succeeds for N+1 on the same partition, the consumer commits offset N+2 and event N is never retried (F-01).
- **Preconditions:** Topic `payments.created` with 1 partition (so ordering is deterministic); consumer running; a way to make exactly one event fail deterministically without modifying application code: e.g. produce record N by hand (with `rpk`/`kcat`) whose `event_id` header is a non-UUID string (TEXT accepted by `processed_events`, rejected by `payment_ledger.event_id UUID`), followed by a valid record N+1.
- **Scenario:** produce N (poison) then N+1 (valid); wait until N+1 is in `payment_ledger`; stop the consumer; start it again.
- **Expected invariant:** no event offset is committed beyond an event that has not been durably applied or explicitly parked (a DLQ). Equivalently, after restart the poison event is either retried or parked, never silently skipped.
- **Observations:** consumer logs; committed group offset (`rpk group describe payflow-consumer-group`) after N+1 and after restart; `payment_ledger` rows; whether N is redelivered.
- **Complexity:** M. **Priority:** P0.

## E2 — Auto-commit commits unprocessed or failed records
- **Hypothesis:** Because `kgo.DisableAutoCommit()` is not set, franz-go's 5 s autocommit commits the offsets of polled records even if the application skipped them (F-02, F-03).
- **Preconditions:** As E1, but with a **single** poison record and no later valid record; optionally a second variant where PostgreSQL is stopped for ~15 s while records are polled (transient `ProcessPayment` failure).
- **Scenario:** produce one poison record (or a valid record while PG is stopped); wait ≥ 2 autocommit intervals (≥ 10 s) with the consumer running and polling; restart the consumer; restart PostgreSQL in the transient variant.
- **Expected invariant:** a record that has not been applied must not be committed (committed offset ≤ offset of the first unapplied record). For the transient variant: after PostgreSQL returns, the event is eventually applied exactly once.
- **Observations:** group committed offset vs. log end offset over time (sample every 1–2 s); ledger content after PG recovery; consumer logs.
- **Complexity:** M. **Priority:** P0.

## E3 — Same idempotency key, different payload
- **Hypothesis:** A second request with the same key but different amount/currency returns the first payment with 201 and no error (F-04), including through the Redis cache-hit path.
- **Preconditions:** API with and without Redis attached (two runs); empty DB.
- **Scenario:** (a) sequential: `POST {100,USD}` then `POST {999,EUR}` with the same key; (b) concurrent: 50 requests with the same key but 2 alternating payloads; (c) repeat (a) after the cache entry exists, then after `FLUSHALL` on Redis.
- **Expected invariant:** at most one payment per key; a request whose payload differs from the stored one must not be reported as successful for the *new* payload (expected: 409/422, or documented behavior). Record what actually happens.
- **Observations:** HTTP status and body for each call; `payments`, `idempotency_keys`, `outbox_events` row counts; which payload won in the concurrent case.
- **Complexity:** S. **Priority:** P0.

## E4 — Three concurrent outbox publishers
- **Hypothesis:** With 3 API replicas, the same outbox rows are published more than once (F-10) but the ledger still ends with exactly one row per payment (F-14).
- **Preconditions:** 3 API instances (processes, not Kubernetes) against one DB and broker; 1 consumer.
- **Scenario:** create 500 payments with distinct keys through a round-robin client; wait until all outbox rows are published and the consumer is idle.
- **Expected invariant:** `COUNT(payment_ledger) = COUNT(payments)`; each `event_id` appears at most once in `payment_ledger`; duplicates on the topic are allowed but must be measured.
- **Observations:** records per `event_id` in the topic (`rpk topic consume` or consumer count), `processed_events` vs. `payment_ledger` counts, count of `published_at IS NULL`, consumer "duplicate" branch hits (e.g. via log or temporary SQL counter).
- **Complexity:** M. **Priority:** P1.

## E5 — Crash between Kafka publish and `MarkPublished`
- **Hypothesis:** A crash (SIGKILL) after `ProduceSync` returns but before the `UPDATE published_at` re-publishes the event on restart; the consumer deduplicates it (F-11).
- **Preconditions:** Single API instance; ability to kill precisely in the window — without changing source: block the `UPDATE` with a table/row lock held from `psql` (`SELECT … FOR UPDATE` on the outbox row) so the publisher blocks after producing, then `kill -9` the API, release the lock.
- **Scenario:** create 1 payment; lock the outbox row; wait until the record is visible in the topic; kill the API; release the lock; start the API; wait.
- **Expected invariant:** the event appears in the topic ≥ 1 time, is applied to the ledger exactly once, and ends with `published_at` set.
- **Observations:** topic record count for the `event_id`; ledger row count; `published_at` before/after restart.
- **Complexity:** M. **Priority:** P1.

## E6 — Broker outage: publisher stall, shutdown latency, recovery
- **Hypothesis:** With the broker unavailable, payment creation still succeeds, the outbox backlog grows, `ProduceSync` blocks without a timeout, and SIGTERM shutdown is delayed or cancels in-flight publishing; events are delivered after recovery (F-13, F-23).
- **Preconditions:** API + consumer + Redpanda; steady low load (e.g. 5 payments/s).
- **Scenario:** stop Redpanda for 60 s; keep creating payments; send SIGTERM to the API during the outage in a second run; restart Redpanda; observe.
- **Expected invariant:** no payment is lost or duplicated in `payments`; every outbox row is eventually published; ledger count = payment count after recovery; shutdown completes within a defined bound.
- **Observations:** API latency/error rate during the outage; backlog (`published_at IS NULL`) over time; time from SIGTERM to process exit; time from broker restart to backlog drain; ledger counts.
- **Complexity:** M. **Priority:** P1.

## E7 — Consumer crash at each commit boundary
- **Hypothesis:** The consumer never creates two ledger rows for one event and never loses an applied event across crashes before/after the DB commit and before/after the offset commit (F-14), subject to the auto-commit behavior of E2.
- **Preconditions:** Consumer instrumented externally only: use `SIGKILL` timed with a PostgreSQL lock (hold a lock on `processed_events` insert path or use `pg_sleep`-style blocking via a lock on `payment_ledger`) to freeze the consumer inside the transaction; and `iptables`/Docker network pause for the broker to freeze it between DB commit and `CommitRecords`.
- **Scenario:** four crash points: (1) before `INSERT processed_events`, (2) after insert but before commit (blocked), (3) after DB commit but before offset commit, (4) after offset commit. Restart after each; repeat with 100 events.
- **Expected invariant:** for every event, `COUNT(payment_ledger WHERE event_id) = 1` after recovery and `processed_events` ↔ `payment_ledger` are 1:1.
- **Observations:** per-event ledger and `processed_events` counts; committed offsets before/after restart; redelivered records.
- **Complexity:** L. **Priority:** P1.

## E8 — PostgreSQL interruption during API creation
- **Hypothesis:** An interruption (restart/connection kill) during `CreatePayment` never leaves an orphaned payment, outbox row or idempotency key, and client retries with the same key converge to one payment (F-06, F-21).
- **Preconditions:** API with a PG pool; load of ~20 concurrent clients using retry-with-same-key logic; `pg_terminate_backend` or `docker restart` of PostgreSQL.
- **Scenario:** run 2,000 payment requests with 200 distinct keys (each key retried until success); terminate backends randomly 5 times during the run.
- **Expected invariant:** for each key: exactly 1 payment, 1 idempotency row, 1 outbox event; no `payments` row without an outbox row or without an `idempotency_keys` row.
- **Observations:** HTTP status distribution (expect 500s during interruption); orphan queries (`LEFT JOIN` checks for each table pair); counts per key.
- **Complexity:** M. **Priority:** P2.

## E9 — Redis down, flushed or holding an inconsistent mapping
- **Hypothesis:** Redis outages/flushes never change idempotency results; a cache entry pointing to a non-existent payment is handled; a cache entry pointing to a *different existing* payment returns that payment (F-20, F-04).
- **Preconditions:** API with Redis; seed payments A and B.
- **Scenario:** (1) stop Redis and send same-key requests; measure latency; (2) `FLUSHALL` between requests; (3) manually `SET payflow:idempotency:<keyOfA>` to a random UUID; (4) manually set it to B's ID.
- **Expected invariant:** PostgreSQL remains authoritative: (1)–(3) return A or create nothing new; (4) documents the exposure of unvalidated cache content (expected to return B — to be confirmed, not assumed).
- **Observations:** per-request latency (Redis timeouts ≈ 500 ms), status/body, DB row counts.
- **Complexity:** S. **Priority:** P2.

## E10 — End-to-end reconciliation soak
- **Hypothesis:** After a moderate mixed workload (duplicate keys, retries, one consumer restart, one broker restart), the four financial tables reconcile exactly, and any discrepancy is explained by E1/E2/E4.
- **Preconditions:** Full local stack; k6 `tests/load/payment-create.js` pointed at the local API (not the NodePort); a second script replaying 10 % of keys with the same payload.
- **Scenario:** 10 minutes at modest rate (e.g. 20 req/s), restart consumer once and broker once mid-run; then drain for 2 minutes. Run reconciliation SQL.
- **Expected invariants:** (a) `payments` = distinct keys in `idempotency_keys`; (b) `outbox_events` = `payments`, all published; (c) `payment_ledger` = `payments` (one row per payment); (d) `processed_events` = `payment_ledger`; (e) no ledger amount/currency differs from its payment.
- **Observations:** the five counts, the list of payments without a ledger row (with their offsets from the topic), per-stage lag.
- **Complexity:** M. **Priority:** P2.

---

## Out of scope for this plan (not proposed)
Kubernetes deployment testing (F-09 is a static configuration gap that does not need an experiment), performance benchmarking, security testing, and any code change or remediation.
