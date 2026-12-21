# PayFlow — Refunds and Cancellations Design

**Status:** Proposed — Design Spike #16  
**Scope:** Architecture and design only. No implementation included.

## 1. Objectives

Define how PayFlow handles:
- Payment cancellation.
- Full and partial refunds.
- Concurrent refund requests.
- Refund idempotency.
- Financial ledger integrity.
- Event publishing and failure recovery.

The design must preserve the existing payment lifecycle, transactional outbox and immutable ledger principles.

## 2. Cancellation

Cancellation is permitted only while a payment is `PENDING`.

| Current state | Requested state | Allowed |
|---|---|---|
| PENDING | CANCELLED | Yes |
| PROCESSING | CANCELLED | No |
| SUCCEEDED | CANCELLED | No |
| FAILED | CANCELLED | No |

Cancellation must use an atomic conditional update.

The cancellation operation must compete safely with the `PENDING → PROCESSING` transition. Only one operation can succeed.

A successful cancellation publishes `payment.cancelled` through the transactional outbox.

A successful payment must be refunded, not cancelled.

## 3. Refund Domain Model

Refunds are separate entities linked to their original payments.

The original payment remains `SUCCEEDED`, regardless of whether it is partially or fully refunded.

A refund should contain, at minimum:

- Refund ID.
- Original payment ID.
- Refund amount.
- Currency.
- Refund status.
- Idempotency key.
- Created and updated timestamps.

Multiple partial refunds are supported.

Example:

| Entity | Amount | Status |
|---|---:|---|
| Original payment | ₹1,000 | SUCCEEDED |
| Refund 1 | ₹300 | SUCCEEDED |
| Refund 2 | ₹200 | SUCCEEDED |

Total refunded: ₹500. Remaining refundable balance: ₹500.

## 4. Refund Lifecycle

The proposed refund lifecycle is:

`PENDING → PROCESSING → SUCCEEDED`

or

`PENDING → PROCESSING → FAILED`

Refunds in `PENDING` and `PROCESSING` reserve refundable balance.

A failed refund releases its reservation only when failure is confirmed.

An uncertain external provider response must not automatically release the reservation. The refund remains unresolved until its outcome can be established.

## 5. Concurrency and Refund Balance

Refund requests for the same payment must be serialized.

Use PostgreSQL row-level locking (`SELECT ... FOR UPDATE`) on the original payment inside a database transaction.

The transaction must:

1. Lock the original payment.
2. Calculate the refundable balance.
3. Include successful, pending and processing refunds in the reserved amount.
4. Reject requests exceeding the remaining refundable balance.
5. Create the refund and reserve its amount.
6. Persist the associated outbox event.
7. Commit.

Refunds for different payments can execute concurrently.

The invariant is:

`Total succeeded + pending + processing refunds ≤ Original payment amount`

## 6. Refund Idempotency

Each refund request must have its own idempotency key.

The same key and same request payload must replay the existing refund result.

The same key with a different payload must return a conflict.

Concurrent requests using the same key must not create duplicate refunds.

The idempotency mechanism must remain consistent with PayFlow's existing payment idempotency approach.

## 7. Ledger Representation

Original ledger entries must never be modified or deleted.

A successful refund creates new compensating ledger entries linked to:

- The original payment.
- The refund record.

Partial refunds must be supported.

Refund status changes and corresponding successful refund ledger entries must be committed atomically.

Failed refunds must not create successful refund ledger entries.

## 8. Event Publishing

Use PayFlow's existing transactional outbox.

Proposed events:

- `refund.created`
- `refund.succeeded`
- `refund.failed`
- `payment.cancelled`

The refund record and `refund.created` event must be persisted atomically.

On successful refund completion, the refund status, compensating ledger entries and `refund.succeeded` event must be committed atomically.

Confirmed failure must persist the failed status and `refund.failed` event atomically.

Consumers must be idempotent and tolerate duplicate event delivery.

## 9. Failure Handling

- Validation failures must not create refund records.
- Insufficient refundable balance must reject the request.
- Duplicate requests must not create additional refunds.
- Transient infrastructure failures must not incorrectly mark refunds as failed.
- Uncertain external provider outcomes must retain the reservation.
- Recovery must be able to establish the actual refund outcome before releasing reserved balance.

## 10. Follow-up Implementation Work

The design should be broken into separate implementation issues:

1. Implement refund domain model and database schema.
2. Implement refund creation and idempotency.
3. Implement refundable balance reservation and concurrency protection.
4. Implement refund lifecycle and processing.
5. Implement compensating ledger entries.
6. Implement refund and cancellation outbox events.
7. Implement cancellation with concurrency protection.
8. Add integration, concurrency, failure recovery and idempotency tests.
9. Document refund and cancellation API contracts.

## 11. Design Principles

- Preserve the original payment record.
- Treat refunds as independent financial operations.
- Never mutate historical ledger entries.
- Enforce balance invariants at the database transaction boundary.
- Keep refund processing idempotent.
- Use the transactional outbox for reliable event delivery.
- Never release reserved funds when an external outcome is uncertain.

**Implementation status:** Not implemented. This document defines the proposed architecture for subsequent implementation work.
