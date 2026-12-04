# PayFlow — Phase 2 Experiment Report (E1, E2, E3)

Baseline commit `3e54822f49321c531a5cca6f91c100df17771e00` (`main`). Application source was **not modified** (`git diff` empty; only `review/` is untracked). All times are UTC on 2026-12-02. All raw artifacts are in `review/phase-2/evidence/` (paths below are relative to it).

## 0. Environment and versions

Source: `logs/01_versions.log`, `logs/00_setup.log`.

| Item | Value |
|---|---|
| Host | macOS (Darwin, x86_64), Docker 29.10.1 (client and server) |
| Go toolchain used to build | `golang:1.26` → go1.26.11 linux/amd64 (`sha256:dd1390438221…`); `go.mod` says `go 1.26.5` |
| Binaries | `cmd/api`, `cmd/consumer`, built with `CGO_ENABLED=0` from the **read-only mounted working tree**, output to `/tmp/pf2-bin` (outside the repo). sha256 `api=1b890525…`, `consumer=8c3c4136…` |
| Kafka client | `twmb/franz-go v1.21.6` (from `go.mod`; consumer sets no `DisableAutoCommit`) |
| PostgreSQL | `postgres:16-alpine` `sha256:81e77a48…` → PostgreSQL 16.16 |
| Redpanda | `redpandadata/redpanda:latest` `sha256:260532f70fd8…` → rpk/Redpanda v26.3.1 (single node, 1 partition topic) |
| Redis | `redis:7-alpine` `sha256:7f7d30b7fdd0…` → Redis 7.4.12 |
| App runtime image | `alpine:latest` `sha256:865b95f46d98…` |

Isolation: dedicated network `pf2-net` and dedicated containers `pf2-pg`, `pf2-rp`, `pf2-redis` (names are all `pf2-*`; nothing pre-existing was touched). Each experiment used its own database (`base`, `e1`, `e2`, `e3`) with migrations 1–6. The topic name `payments.created` and group `payflow-consumer-group` are hard-coded in the application, so the topic and group were deleted and recreated (1 partition) before each experiment on the dedicated Redpanda. Consumer and publisher are the original binaries with defaults (no configuration changed).

Fault injection: a temporary PostgreSQL `BEFORE INSERT` trigger on `payment_ledger` that raises `SQLSTATE 53300` only for payment ids listed in a temporary table `pf2_fault` (`sql/fault_install.sql`, applied by `scripts/lib.sh`). Activation = insert the payment id; removal = drop trigger, function and table. The trigger never touches `processed_events`.

Observation tooling: a monitor loop inside the Redpanda container sampled `rpk group describe` roughly every 0.2–0.4 s (sampling resolution is bounded by `rpk` execution time) and wrote UTC timestamps (`logs/e1_offset_monitor.log`, `logs/e2_offset_monitor.log`). Consumer logs were captured with `docker logs -t`. Broker-side commit records were read from `__consumer_offsets` (`logs/e*_consumer_offsets_topic.log`; values are binary, but record timestamps and the member id are readable).

## 1. Healthy baseline (before any fault)

Script `scripts/02_baseline.sh`, log `logs/02_baseline.log` (DB `base`).

| Step | Observation |
|---|---|
| POST /payments `{100, USD}` | HTTP 201, payment `637ec47b-f33f-4cde-9bf6-9e67735dff61` |
| Outbox | event `cf8aa002-bf1f-4a59-806e-2d9cd467edb9` (`PaymentCreated`) created for that payment (the first query ran before the publisher tick, so it showed `published=f`) |
| Publication | the publisher marked the event published within about 3 s |
| Consumer | log `payment event processed successfully … partition=0 offset=0` |
| DB | `processed_events` has `cf8aa002…`; `payment_ledger` has `event_id cf8aa002…`, `payment_id 637ec47b…`, 100 USD |
| Group | `payflow-consumer-group` CURRENT-OFFSET = 1, LAG = 0 |

Limitation: in this baseline log the "record on broker" dump failed because of an `rpk` format-string error in my script. The record content on the broker is shown for E1/E2 instead (`logs/e1_broker_records.log`, `logs/e2_broker_records.log`). Delivery of the baseline event is evidenced by the consumer log (`offset=0`) and the committed offset of 1.

## 2. E1 — Valid event loss with a later success on the same partition (F-01)

Scripts `scripts/03_e1.sh` · logs `logs/03_e1_run.log`, `logs/e1_consumer.log`, `logs/e1_offset_monitor.log`, `logs/e1_broker_records.log`, `logs/e1_consumer_offsets_topic.log`, `logs/e1_consumer_control.log`.

### Hypothesis
A valid event that fails because of a temporary PostgreSQL error can be skipped permanently when a later event on the same partition succeeds and its offset is committed.

### Actual setup
- Fresh DB `e1`, fresh 1-partition topic, group deleted.
- Two payments created through the real API (publisher running inside the API process), consumer **not** running while they were produced.
  - **A**: payment `b9ee312e-13e7-473b-9750-8de53f264325` (111 USD), outbox event `36dc0487-39ec-4c10-9539-6902dd4a069c`, Kafka partition 0 **offset 0**.
  - **B**: payment `b435b4a7-365f-4416-8cb7-db4c7fd30816` (222 USD), outbox event `9a935c6f-d853-4cb7-bec9-cd07826cb6e9`, Kafka partition 0 **offset 1**.
- API stopped after both events were published, so the topic content was fixed (`logs/e1_broker_records.log` shows both records with their `event_id` headers and valid JSON).
- Fault trigger installed and activated for payment A only; then the original consumer was started (first start of the group).

### Execution timeline (UTC)
| Time | Event |
|---|---|
| 12:09:46.541 / 12:09:49.705 | POST A / POST B (HTTP 201 each) |
| 12:09:52.261 | both outbox events published; broker offsets 0 and 1 |
| 12:09:54.107 | **fault active** for A |
| 12:09:54.547 | consumer container started |
| 12:09:55.395 | consumer log `consumer started`; `__consumer_offsets` join record at 12:09:55.411 |
| 12:09:55.449 | consumer log `ERROR failed to process payment event event_id=36dc0487… payment_id=b9ee312e… error="ERROR: pf2 injected fault … (SQLSTATE 53300)"` |
| 12:09:55.457 | broker `__consumer_offsets` **commit record** for `payments.created` (record timestamp 1796213395457 ms) |
| 12:09:55.463 | consumer log `payment event processed successfully event_id=9a935c6f… offset=1` |
| 12:09:55.550 | monitor first sees `committed=2` (previous sample `committed=-`) |
| 12:09:55 – 12:10:09 | 14 s observation (>2 auto-commit intervals); `committed=2` constant; only that single commit record appears for this consumer instance |
| 12:10:10.615 | **fault removed** (trigger/function/table dropped) |
| 12:10:10.933 / 12:10:11.522 | consumer stopped by SIGTERM (`consumer shutdown requested`) / restarted (`consumer started`) |
| 12:10:11 – 12:10:26 | 15 s observation after restart |
| 12:10:26 | A still has no `processed_events` / `payment_ledger` row; committed offset 2, LAG 0 |
| 12:10:28 | **Control** (outside the observation window): group deleted, consumer restarted → A applied |

### Expected invariant
Every valid event on the partition eventually has exactly one ledger row and one `processed_events` row; a failed event is retried before a later offset is committed.

### Observed behavior
Per-event reconciliation (`recon` output in `logs/03_e1_run.log`):

| Event ID | Payment | Kafka offset | processed_events | ledger rows | During fault | After fault removal + restart |
|---|---|---|---|---|---|---|
| `36dc0487-39ec-4c10-9539-6902dd4a069c` (A) | `b9ee312e…` | 0 | 0 | 0 | **absent** | **absent** |
| `9a935c6f-d853-4cb7-bec9-cd07826cb6e9` (B) | `b435b4a7…` | 1 | 1 | 1 | applied | applied (not duplicated) |

- The committed group offset for partition 0 advanced to **2**, i.e. past A (offset 0) and B (offset 1). After the restart the consumer fetched nothing further: LAG 0, no log line for A.
- The fault was the only reason A failed: the error text is the injected exception, the payload and header of A are valid (`logs/e1_broker_records.log`), and in the **control** run (group deleted, same consumer binary, no fault) A was applied (`processed_events` 1, `payment_ledger` 1 for `36dc0487…`; B not duplicated, `logs/03_e1_run.log` end section).
- A's transaction rolled back including its `processed_events` marker: `processed_events` contained only B's event id while the fault was active (`select event_id from processed_events` → `9a935c6f…`).

### Causal isolation of the commit mechanism
- Timing: the commit record was written at 12:09:55.457, 46 ms after the group join record (12:09:55.411) and 6 ms before the consumer's log line for B's success. The default auto-commit interval is 5 s. E2 below measured the first auto-commit about 4.99 s after the join. A commit 46 ms after the join is therefore consistent with the explicit `CommitRecords(B)` call and not with the 5 s timer.
- Only one commit record exists for that consumer instance, so there is no separate later auto-commit record (an auto-commit of an unchanged offset would not be expected anyway).
- What this does **not** prove: nothing in the broker record or the logs labels the commit as explicit versus auto. Proving it independently would require modifying the application (e.g. disabling auto-commit) or intercepting the Kafka protocol, which was out of scope. The mechanism is therefore *strongly supported by timing, not independently isolated*.

### Raw evidence
`scripts/03_e1.sh`, `sql/fault_install.sql`, `logs/03_e1_run.log`, `logs/e1_consumer.log`, `logs/e1_offset_monitor.log`, `logs/e1_broker_records.log`, `logs/e1_consumer_offsets_topic.log`, `logs/e1_consumer_control.log`.

### Verdict
- End-to-end hypothesis (valid event lost permanently after a later success commits past it): **EXPERIMENT VERIFIED**.
- Attribution of the offset advance to explicit `CommitRecords` rather than auto-commit: **PARTIALLY VERIFIED** (timing evidence only).

### Limitations and alternative explanations
- The fault is persistent until removed (a trigger), not a short transient outage; it models "a transient error occurred while A was being processed". The relevant property is that no retry happens before the offset is committed, which does not depend on the error's duration.
- Both events were already in the topic before the consumer started, so they arrived in one fetch. Whether A and B land in the same fetch in production depends on timing; the consumer's skip-and-continue behavior (`return` in the `EachRecord` callback) applies to any later record regardless, but this run did not test a case where A and B arrive in separate fetches.
- The monitor sampling interval is about 0.2–0.4 s, so "offset visible at 12:09:55.550" is an upper bound on commit time; the broker record timestamp (12:09:55.457) is the precise time.
- Single run; no repetitions.

## 3. E2 — Auto-commit of a failed valid event with no later record (F-02)

Scripts `scripts/04_e2.sh` · logs `logs/04_e2_run.log`, `logs/e2_consumer.log`, `logs/e2_offset_monitor.log`, `logs/e2_broker_records.log`, `logs/e2_consumer_offsets_topic.log`, `logs/e2_consumer_control.log`.

### Hypothesis
The original consumer can commit an offset for an unsuccessfully processed event through franz-go auto-commit, even when no later successful record exists.

### Actual setup
- Fresh DB `e2`, fresh 1-partition topic, group deleted.
- Exactly one event: payment A `d16cf9d6-b842-4633-afc4-12ef121867ed` (333 USD), outbox event `b282ef39-56d8-477d-8b3d-daa1066fc5dc`, Kafka partition 0 offset 0 (`logs/e2_broker_records.log`).
- The API (and its publisher) was stopped after publication, so no further record could be produced. The topic's high watermark stayed 1 (`LOG-END-OFFSET 1`).
- Fault trigger active for A before the consumer was started.

### Execution timeline (UTC)
| Time | Event |
|---|---|
| 12:13:24.878 | POST A (HTTP 201) |
| 12:13:27.930 | A published (offset 0) |
| 12:13:41.382 | **fault active** |
| 12:13:41.765 | consumer container started |
| 12:13:42.472 | consumer log `consumer started`; `__consumer_offsets` join record at 12:13:42.491 |
| 12:13:42.530 | consumer log `ERROR failed to process payment event event_id=b282ef39… ` (injected SQLSTATE 53300) |
| 12:13:42.2 – 12:13:47.5 | monitor: `committed=-` |
| 12:13:47.483 | broker `__consumer_offsets` commit record (timestamp 1796213627483 ms), 4.992 s after the join record |
| 12:13:47.600 | monitor first sees `committed=1` |
| 12:13:42 – 12:14:04 | 22 s observation (> 4 intervals of 5 s); consumer still running; the log contains **no** success line |
| 12:14:05.528 | **fault removed** |
| 12:14:05.629 / 12:14:06.170 | consumer stopped (SIGTERM) / restarted |
| 12:14:06 – 12:14:21 | 15 s observation: nothing applied; committed offset 1, LAG 0 |
| 12:14:31 | **Control**: group deleted, consumer restarted → A applied |

### Expected invariant
A failed event's offset is not committed; after the fault is removed, the consumer re-reads A and applies it.

### Observed behavior
- No successful record existed (`logs/e2_consumer.log` has exactly one ERROR line and no `processed successfully` line), so the explicit `CommitRecords` call at `cmd/consumer/main.go:193` was never reached for any record.
- Reconciliation for event `b282ef39-56d8-477d-8b3d-daa1066fc5dc` (payment `d16cf9d6…`): `processed_events` 0, `payment_ledger` 0 while the fault was active and after fault removal + restart.
- The committed offset moved from none (`-`) to **1** (past A at offset 0) about 5.0 s after the group join, with the consumer idle in `PollFetches`, and stayed 1 afterwards.
- After the fault removal and consumer restart, A was **not** recovered (LAG 0).
- Control: with the group deleted and the same consumer binary and no fault, A was applied (`processed_events` 1, `payment_ledger` 1) — A was a valid event.

### Raw evidence
`scripts/04_e2.sh`, `logs/04_e2_run.log`, `logs/e2_consumer.log`, `logs/e2_offset_monitor.log`, `logs/e2_broker_records.log`, `logs/e2_consumer_offsets_topic.log`, `logs/e2_consumer_control.log`.

### Verdict
**EXPERIMENT VERIFIED.** The offset advanced past a failed, unapplied event with no explicit commit possible; the only remaining commit mechanism in the consumer is the library's default auto-commit (the consumer sets no `DisableAutoCommit`), and the commit arrived at the default 5 s interval.

### Limitations and alternative explanations
- The auto-commit attribution is by elimination plus timing (no explicit commit code path ran; commit at 4.99 s after join matches the 5 s default). I did not observe the library's internal call. A consumer-group rebalance or the `kgo` client's own commit-on-fetch behavior is not separately excluded, but the logs show a single join and no rebalance.
- Single run; the fault was persistent until removed.
- Record timestamps were taken on the broker; log timestamps on the Docker host path; clocks are on the same machine, but small skew (a few ms) cannot be excluded.

## 4. E3 — Idempotency key reused with a different payload (F-04)

Script `scripts/05_e3.sh` · logs `logs/05_e3_run.log`, `logs/e3_case*.txt`, `logs/e3_caseB_cache_entry.txt`, `logs/e3_db_state.txt`, `logs/e3_api_redis.log`, `logs/e3_api_noredis.log`.

### Hypothesis
Reusing an idempotency key with different payment parameters returns the original payment with HTTP 201 and no explicit conflict indication.

### Actual setup
Fresh DB `e3`, fresh Redis keyspace (`FLUSHALL`, `CONFIGRESETSTAT`). Two instances of the original API binary against the same DB:
- `pf2-api-redis` (port 18080): Redis enabled (`pf2-redis:6379`).
- `pf2-api-noredis` (port 18081): `REDIS_ADDR` points at a non-existent host, so every cache call fails and falls back to PostgreSQL ("Redis disabled").

All requests used `curl` against `POST /payments` with header `Idempotency-Key`.

Path discrimination counters (sampled 2 s after each request so statistics flush): Redis `keyspace_hits`/`keyspace_misses` (`INFO stats`) and PostgreSQL `pg_stat_user_indexes.idx_scan` for `idempotency_keys_pkey` and `payments_pkey`. Code reading: a cache hit reads only `payments` by id; the database path first reads `idempotency_keys` by key (`internal/service/payment_service.go:79-125`).

### Case A — PostgreSQL path (no Redis)
| Request | HTTP | Response body |
|---|---|---|
| A1: key `K-A`, `{amount:100,currency:"USD"}` | `201 Created` | `{"ID":"cc99894f-dfb5-42d5-81f1-b0d3531910b4","Amount":100,"Currency":"USD","Status":"PENDING","CreatedAt":"0001-01-01T00:00:00Z"}` |
| A2: key `K-A`, `{amount:999,currency:"EUR"}` | `201 Created` | `{"ID":"cc99894f-dfb5-42d5-81f1-b0d3531910b4","Amount":100,"Currency":"USD","Status":"PENDING","CreatedAt":"2026-12-02T12:15:28.644223Z"}` |

- Same payment ID returned; the response carries the **original** amount/currency; there is no warning/conflict header or body field. Response headers contain only `Content-Type`, `Date`, `Content-Length`.
- Path evidence: Redis counters unchanged across A1/A2 (`keyspace_hits:0 keyspace_misses:4`, i.e. this instance never touched Redis; Redis had no keys). PostgreSQL scans: `idempotency_keys_pkey` 0→1→2 and `payments_pkey` 0→1→2 (A2 read the key row and then the payment).

### Case B — Redis cache-hit path
| Request | HTTP | Response body |
|---|---|---|
| B1: key `K-B`, `{100,"USD"}` | `201 Created` | `{"ID":"c831d2c4-0cfd-4a4b-aaf9-827c6072963d","Amount":100,"Currency":"USD","Status":"PENDING","CreatedAt":"0001-01-01T00:00:00Z"}` |
| B2: key `K-B`, `{999,"EUR"}` | `201 Created` | `{"ID":"c831d2c4-0cfd-4a4b-aaf9-827c6072963d","Amount":100,"Currency":"USD","Status":"PENDING","CreatedAt":"2026-12-02T12:15:39.522322Z"}` |

- Cache entry verified after B1: `payflow:idempotency:K-B => c831d2c4-0cfd-4a4b-aaf9-827c6072963d (ttl 86399s)` (`logs/e3_caseB_cache_entry.txt`). The cache stores only the payment id, not the payload.
- Path evidence for B2: `keyspace_hits` 2→3 (+1), `idempotency_keys_pkey` unchanged at 3, `payments_pkey` 3→4 (+1). That is the signature of a cache hit followed by a payment read, with no `idempotency_keys` lookup.
- Caveat: the Redis hit counter after B1 (`2`) also includes my own `redis-cli GET` of the key and one additional hit I did not attribute; the B2 delta of +1 is the evidence used. Counter values at "start" (`misses:4`) were non-zero before any API request and are unexplained; only deltas are used.

### Case C — positive control (identical payload)
| Request | HTTP | Result |
|---|---|---|
| C1 `K-C1` `{100,"USD"}` twice via the no-Redis instance (PG path) | 201, 201 | both `efeb13d1-6f9d-4cf6-88a4-32cde6ee9edb`, 100 USD |
| C2 `K-C2` `{100,"USD"}` twice via the Redis instance (cache path) | 201, 201 | both `cd98dc5b-9e75-458f-8865-591bcc40da4f`, 100 USD |

(Replays return a populated `CreatedAt`, while the first response shows the zero time `0001-01-01T00:00:00Z`; this is the F-07 inconsistency, visible in every first response above.)

### Stored state per key (`logs/e3_db_state.txt`)
| Key | payment_id | amount | currency | payment rows | outbox rows |
|---|---|---|---|---|---|
| K-A | `cc99894f-dfb5-42d5-81f1-b0d3531910b4` | 100 | USD | 1 | 1 |
| K-B | `c831d2c4-0cfd-4a4b-aaf9-827c6072963d` | 100 | USD | 1 | 1 |
| K-C1 | `efeb13d1-6f9d-4cf6-88a4-32cde6ee9edb` | 100 | USD | 1 | 1 |
| K-C2 | `cd98dc5b-9e75-458f-8865-591bcc40da4f` | 100 | USD | 1 | 1 |

Totals: `payments` 4, `idempotency_keys` 4, `outbox_events` 4. The outbox payloads carry the original amount/currency; no 999/EUR payment exists anywhere.

### Expected invariant
Under the common idempotency convention, a request that reuses a key with a different payload would be rejected or flagged. The repository does **not** define such a contract (README line 66 says only "Idempotency-key handling to prevent duplicate payment creation, including concurrent requests"; `grep` for `409|Conflict|mismatch` finds nothing relevant in the code). The invariant actually defined by the project — "no duplicate payment per key" — holds.

### Verdict
**EXPERIMENT VERIFIED** for the observed behavior: on both the PostgreSQL path and the Redis cache-hit path, a reused key with a different amount and currency returns HTTP 201 with the original payment and no conflict indication.
Contract assessment (separate from the observation): the project documents no required mismatch behavior, so this is **not** claimed as a violation of a documented contract. It is a behavior gap relative to the widely used convention.

### Limitations
- One instance with Redis unreachable was used for "Redis disabled" instead of a configuration switch (the application has no switch).
- Path evidence is based on counters, not on SQL statement tracing.
- Concurrent different-payload requests were not tested (out of scope).

## 5. Reproducibility
Run `scripts/00_setup.sh`, then `02_baseline.sh`, `03_e1.sh`, `04_e2.sh`, `05_e3.sh`, then `99_cleanup.sh` (all use `scripts/lib.sh`). The scripts assume Docker, the repository root resolved automatically by `scripts/lib.sh` (override with `REPO=`), and `perl` for millisecond timestamps. Note `scripts/lib.sh` was edited twice during the run (`rpk` format strings); the final version is stored, and the E1 broker/commit dumps were captured after the run with the same final helpers because the in-run dumps had failed (this is why `logs/03_e1_run.log` shows an `rpk` format error and an empty `__consumer_offsets` section).

## 6. Cleanup
`logs/99_cleanup.log`: containers `pf2-pg`, `pf2-rp`, `pf2-redis` removed with their anonymous volumes (`rm -fv`), network `pf2-net` removed, `/tmp/pf2-bin` and temp files removed; no `pf2*` container/network remains; 8 pre-existing containers were left running and untouched. Docker images pulled/used (`golang:1.26`, `redpandadata/redpanda:latest`, `redis:7-alpine`, `postgres:16-alpine`, `alpine:latest`) were kept for reuse. `git diff` is empty; `git status` shows only the untracked `review/` directory.
