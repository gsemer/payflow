# PayFlow — Phase 2 Findings Update (F-01, F-02, F-04)

Baseline commit `3e54822f49321c531a5cca6f91c100df17771e00`. Details, timelines and raw evidence: `EXPERIMENT_REPORT.md` and `evidence/`. The Phase 1 reports in `review/phase-1/` were **not edited**; this document only supplements them. Only F-01, F-02 and F-04 were tested, so the other Phase 1 findings are unchanged.

## 1. Updated status

| Finding | Phase 1 class | Phase 2 experiment | Updated status |
|---|---|---|---|
| **F-01** Consumer commits past a failed event | SOURCE VERIFIED (mechanism) | E1 | **End-to-end loss: EXPERIMENT VERIFIED.** The commit mechanism (explicit `CommitRecords` vs. auto-commit): **PARTIALLY VERIFIED** (timing evidence only). |
| **F-02** Auto-commit left enabled | DEFECT CANDIDATE | E2 | **EXPERIMENT VERIFIED.** The offset advanced past a failed event with no explicit commit possible. Promoted from DEFECT CANDIDATE to a demonstrated behavior. |
| **F-04** Same key, different payload → original payment, HTTP 201 | SOURCE VERIFIED | E3 | **EXPERIMENT VERIFIED** on both the PostgreSQL path and the Redis cache-hit path. The contract status is unchanged: the repository defines no required mismatch behavior. |

## 2. What was experimentally verified vs. inferred from source

### Experimentally verified (observed in a running system)
- **E1:** Two valid events on one single-partition topic (A at offset 0, B at offset 1). A's ledger insert was rejected by an injected PostgreSQL trigger, and B was unaffected. The consumer logged A's failure and B's success within 14 ms. The group offset became **2** (past both). After the fault was removed and the consumer restarted, A stayed unapplied (`processed_events` 0, `payment_ledger` 0 for event `36dc0487-39ec-4c10-9539-6902dd4a069c`, payment `b9ee312e-13e7-473b-9750-8de53f264325`), with consumer lag 0. B (`9a935c6f-d853-4cb7-bec9-cd07826cb6e9`) has exactly one ledger row. A control run with the group reset applied A, so A was a valid event whose only obstacle was the injected fault.
- **E2:** One valid event (`b282ef39-56d8-477d-8b3d-daa1066fc5dc`, payment `d16cf9d6-b842-4633-afc4-12ef121867ed`) and no later record. It failed with the injected error. The consumer never logged a success, so no explicit commit ran. Even so, the committed offset moved from none to 1 about 5 s (4.99 s) after the group join, matching the default 5 s auto-commit interval. A stayed unapplied after the fault was removed and the consumer restarted. The control run applied A.
- **E3:** For a reused key with `{999, EUR}`, both paths returned HTTP 201 with the original payment (`Amount 100`, `Currency USD`, same payment ID), no conflict header or field. Redis path and PostgreSQL path were distinguished by Redis hit counters and PostgreSQL index-scan counters. State per key: 1 payment row, 1 idempotency row, 1 outbox row; no 999 EUR payment exists. Identical-payload replays returned the same payment (positive control).

### Source-level inference (not demonstrated by these runs)
- That the explicit `client.CommitRecords` call at `cmd/consumer/main.go:193` is what advanced the offset in E1. The commit record appeared 46 ms after the group join (and 6 ms before B's success log), far before a 5 s auto-commit tick, which is consistent with the explicit call. It is not independently isolated.
- Behavior under real outages: PostgreSQL unavailable for a period, the consumer crashing between database commit and offset commit, or the broker being unavailable. These were not run. The extrapolation that every record polled during a longer PostgreSQL outage would be skipped the same way is **plausible from source and from E1/E2, but untested**.
- Other franz-go details (e.g. exactly when auto-commit includes records skipped by `fetches.Errors()` handling at `cmd/consumer/main.go:72-82`) remain source-level only.

## 3. Is event loss demonstrated for valid events under temporary infrastructure failure?

**Yes, with a precise scope.** For a valid event whose ledger transaction fails because of a PostgreSQL error, the event is not retried and is not applied after the error clears and the consumer restarts. This was shown twice: in E1 (a later event succeeded) and in E2 (no later event exists). Observed outcome: payment exists, outbox event is marked published, Kafka record exists, consumer offset is past it, and no ledger row or processed-event marker exists.

Scope limits: the "temporary" error was simulated by a database trigger that rejected one specific payment's ledger insert until it was removed, not by stopping PostgreSQL or the network. It reproduces the application-visible effect (a failed `ProcessPayment` transaction) but not connection-level failure modes. Each experiment ran once. Recovery here would need an operator action such as resetting the group offset, which the control run confirmed works; the application itself has no retry, re-drive or dead-letter mechanism.

## 4. Were explicit-commit and auto-commit effects independently established?

| Mechanism | Independently established? | Basis |
|---|---|---|
| Auto-commit advances past a failed record | **Yes** (E2) | No success occurred, so `CommitRecords` was never reached; the offset still advanced, at the default 5 s interval. |
| Explicit `CommitRecords` advances past a failed record when a later record succeeds | **Not independently** (E1) | Strong timing evidence (commit 46 ms after join; auto-commit measured at ~5 s in E2; one commit record only), but no signal distinguishes the two mechanisms. Isolating it would need changing the application (e.g. disabling auto-commit) or intercepting the Kafka protocol, both out of scope. |

Practical consequence: either mechanism alone is sufficient to lose the event. Removing only one of them would not close the gap shown by the other experiment.

## 5. Practical impact within the declared educational scope

PayFlow declares itself a learning and reference project (`README.md:9`), so these results are not production outages. They matter for what the project teaches:

- The consumer's comments say "Do NOT commit the Kafka offset… Kafka will deliver the event again" (`cmd/consumer/main.go:180-184`), and the README advertises event-driven processing with consumer idempotency. Experiments show the idempotency half works (a duplicate was skipped without a second ledger row in the control runs, because the `processed_events` marker prevents it), while the retry half does not: failed events are skipped and never redelivered. Consumers of the repository could therefore be misled into believing the pipeline gives at-least-once delivery. This is a gap between documented intent and behavior, and it is the most instructive item in the project for a learner.
- The impact on money is bounded by what the project models: one single-entry ledger row per payment-created event. A lost event means a payment with no ledger row; there is no balance or transfer to corrupt, and no reconciliation job exists to detect it.
- F-04 is a contract gap, not a defect against a stated requirement. The idempotency feature in the README is about preventing duplicate creation (which works). Returning a different payment's data with 201 is the common convention violation that a learner should be warned about, but this repository neither promises nor defines mismatch handling.

## 6. Remaining uncertainties
- Exact commit mechanism in E1 (see §4).
- Behavior with real PostgreSQL, network or broker outages, with multiple partitions or consumers, or with records arriving in separate fetches. Not tested.
- Redis counters at experiment start were non-zero before any request and are unexplained; E3 relies only on counter deltas, which are consistent with the code reading.
- Single runs only; no repetition or statistics.
