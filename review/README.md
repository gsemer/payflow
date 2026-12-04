# PayFlow Review Package

Review of PayFlow at baseline commit `3e54822f49321c531a5cca6f91c100df17771e00` (`main`). The application source code was not modified.

## Structure

```
review/
├── README.md                      this file
├── phase-1/                       source-level review
│   ├── ARCHITECTURE.md
│   ├── CORRECTNESS_REVIEW.md      findings F-01..F-24
│   └── VALIDATION_PLAN.md         proposed experiments E1..E10 (only E1-E3 were run)
└── phase-2/                       experimental validation of F-01, F-02, F-04
    ├── EXPERIMENT_REPORT.md       setup, timelines, verdicts
    ├── FINDINGS_UPDATE.md         updated finding status
    └── evidence/
        ├── scripts/               lib.sh, 00_setup … 05_e3, 99_cleanup
        ├── sql/fault_install.sql  test-only fault-injection trigger
        └── logs/                  raw HTTP, consumer/API, offset-monitor, broker and SQL output
```

## Prerequisites

- Docker (images used: `golang:1.26`, `postgres:16-alpine`, `redpandadata/redpanda:latest`, `redis:7-alpine`, `alpine:latest`; exact digests in `phase-2/evidence/logs/01_versions.log`).
- `bash`, `curl`, `perl` (millisecond timestamps), `git`.
- Free local ports 18080, 18081 and 19092.
- Checkout of the PayFlow repository at the baseline commit, with this `review/` directory inside it. `scripts/lib.sh` finds the repository root relative to itself (override with `REPO=/path/to/payflow`).
- The credentials in the scripts (`postgres:postgres`) are throwaway values for disposable, isolated containers.

## Running the experiments

Run from the repository root. Every resource is named `pf2-*` and isolated; the scripts do not touch other containers.

```
cd review/phase-2/evidence
bash scripts/00_setup.sh      # network, Postgres, Redpanda, Redis; builds api/consumer into /tmp/pf2-bin
bash scripts/01_versions.sh   # records versions (optional)
bash scripts/02_baseline.sh   # healthy end-to-end baseline
bash scripts/03_e1.sh         # E1: valid event lost after a later success commits past it
bash scripts/04_e2.sh         # E2: auto-commit advances past a failed event
bash scripts/05_e3.sh         # E3: idempotency key reused with a different payload
```

Each script writes to stdout. The original runs were captured with `| tee logs/<name>.log`. Total run time is about 10 minutes.

Note: `lib.sh` was edited during the original run (rpk format strings). The stored version is final. In `logs/03_e1_run.log` the in-run broker and `__consumer_offsets` dumps are empty because of that. `logs/e1_broker_records.log` and `logs/e1_consumer_offsets_topic.log` were re-captured afterwards.

## Expected results

| Run | Expected outcome |
|---|---|
| Baseline | 1 payment, 1 outbox event, 1 `processed_events` row, 1 ledger row; group offset 1, lag 0 |
| E1 | Event A (offset 0) fails on the injected fault, B (offset 1) is applied. Group offset becomes 2. After fault removal and restart, A stays unapplied. The control run (group deleted) applies A. |
| E2 | The single event fails, no success is logged, and the offset still advances to 1 about 5 s after the group join. It stays unapplied after restart. The control run applies it. |
| E3 | Same key with `{999, EUR}` returns HTTP 201 with the original `{100, USD}` payment, on both the PostgreSQL path and the Redis cache-hit path. 1 payment and 1 outbox row per key. |

IDs, timestamps and image digests will differ between runs. The behavior should match. Detailed verdicts are in `phase-2/EXPERIMENT_REPORT.md`.

## Cleanup

```
bash scripts/99_cleanup.sh
```

This removes the `pf2-*` containers (with volumes), the `pf2-net` network and `/tmp/pf2-bin`. It then prints `git status` and `git diff --stat`, which should show no tracked-file changes. Pulled images are kept. Remove them manually if desired.

## Limitations

- Each experiment ran once, and the fault was a database trigger rather than a real outage.
- The E1 explicit-commit versus auto-commit mechanism is only partially verified (timing evidence).
- Redis was "disabled" in E3 by pointing the API at an unreachable host.
