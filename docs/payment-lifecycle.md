# Payment Lifecycle Design

## 1. Payment States

| State | Meaning | Terminal? |
|---|---|---|
| `PENDING` | Payment has been accepted by `POST /payments`, persisted in `payments`, and an outbox `PaymentCreated` event has been atomically recorded. Asynchronous processing has not started yet. | No |
| `PROCESSING` | Asynchronous processing has begun (the consumer has picked up the `PaymentCreated` event and started processing) and the final outcome has not yet been committed. | No |
| `SUCCEEDED` | Payment processing completed: the corresponding `payment_ledger` row was atomically committed alongside `processed_events` and `payments.status` was updated to `SUCCEEDED`. | **Yes** |
| `FAILED` | Payment processing failed permanently (e.g., non-retryable validation/domain failure or exhausted retries). No `payment_ledger` row was committed. | **Yes** |

---

## 2. State Transition Diagram & Matrix

### Transition Diagram

```mermaid
stateDiagram-v2
    [*] --> PENDING : API CreatePayment (POST /payments)
    PENDING --> PROCESSING : Consumer claims PaymentCreated event
    PENDING --> FAILED : Permanent failure before processing starts
    PROCESSING --> SUCCEEDED : Ledger write committed
    PROCESSING --> FAILED : Permanent processing failure / retries exhausted
    SUCCEEDED --> [*]
    FAILED --> [*]
```

### Inbound & Outbound Transitions

Every state has explicitly defined inbound and outbound transitions:

| State | Valid Inbound Transitions | Valid Outbound Transitions | Notes |
|---|---|---|---|
| `PENDING` | `[*] -> PENDING` | `PENDING -> PROCESSING`, `PENDING -> FAILED` | Initial state created by `POST /payments`. |
| `PROCESSING` | `PENDING -> PROCESSING` | `PROCESSING -> SUCCEEDED`, `PROCESSING -> FAILED` | In-flight state while the consumer processes the payment. |
| `SUCCEEDED` | `PROCESSING -> SUCCEEDED` | None (terminal) | No further transitions in the core payment flow. |
| `FAILED` | `PENDING -> FAILED`, `PROCESSING -> FAILED` | None (terminal) | Retrying a failed payment requires a new `POST /payments` request with a new `Idempotency-Key`. |

### Forbidden Transitions

Enforcement (#13) must reject all transitions not listed above, including:

- Backward transitions: `PROCESSING -> PENDING`, `SUCCEEDED -> PROCESSING`, `SUCCEEDED -> PENDING`, `FAILED -> PROCESSING`, `FAILED -> PENDING`.
- Terminal-to-terminal transitions: `SUCCEEDED -> FAILED`, `FAILED -> SUCCEEDED`.
- Duplicate/self-transitions (`X -> X`) must be handled idempotently (no-op without emitting duplicate history or events).

---

## 3. Transition Triggers & Ownership

PayFlow is a learning and distributed-systems platform without an external payment service provider (PSP). Each transition is triggered as follows:

| Transition | Trigger in PayFlow | Owner / Location |
|---|---|---|
| `[*] -> PENDING` | `POST /payments` creates `payments`, `outbox_events` (`PaymentCreated`), and `idempotency_keys` in one PostgreSQL transaction. | API: `PaymentService.CreatePayment` (`internal/service/payment_service.go`) |
| `PENDING -> PROCESSING` | Consumer (`cmd/consumer`) picks up the `PaymentCreated` message from `payments.created` and transitions the payment to `PROCESSING` before executing the ledger write. | Consumer (`cmd/consumer/main.go`) + `PaymentRepository` |
| `PROCESSING -> SUCCEEDED` | Consumer atomically inserts `processed_events`, inserts `payment_ledger`, and updates `payments.status = 'SUCCEEDED'` (guarded by `WHERE id = $1 AND status = 'PROCESSING'`) in **one PostgreSQL transaction**. | Consumer: `LedgerRepository.ProcessPayment` (`internal/repository/ledger_repository.go`) |
| `PENDING -> FAILED` / `PROCESSING -> FAILED` | Consumer encounters a **permanent** (non-retryable) failure (e.g., invalid payload/domain rule violation, simulated failure trigger, or exhausted retry budget) and updates `payments.status = 'FAILED'`. **Transient** DB/network errors must roll back and retry without marking `FAILED`. | Consumer (`cmd/consumer/main.go`) + `PaymentRepository` |

### Outbox Events
- `[*] -> PENDING` emits the existing `PaymentCreated` event to `outbox_events` (relayed to `payments.created`).
- `PENDING -> PROCESSING`, `PROCESSING -> SUCCEEDED`, and `* -> FAILED` do **not** emit outbox events in Phase 1; the consumer updates `payments.status` directly in PostgreSQL.
- Lifecycle outbox events (`PaymentSucceeded`, `PaymentFailed`) are deferred until downstream consumers exist.

---

## 4. Room for Refunds and Cancellations

- **Cancellations:** `CANCELLED` can be added later as a terminal state before settlement (`PENDING -> CANCELLED`) without changing `SUCCEEDED` or `FAILED`.
- **Refunds:** Refunds can live in a separate `refunds` table linked by `payment_id` (supporting full or partial refunds) so `payments.status = SUCCEEDED` stays simple and does not need to be redesigned later.

### Proposed Future Diagram (Cancellation & Refunds)

```mermaid
flowchart LR
    PENDING -->|"Future cancellation"| CANCELLED["CANCELLED (terminal)"]
    PENDING --> PROCESSING
    PROCESSING --> SUCCEEDED["SUCCEEDED (terminal)"]
    PROCESSING --> FAILED["FAILED (terminal)"]
    SUCCEEDED -.->|"Separate refunds table (payment_id)"| RI["Refund INITIATED"]
    RI --> RP["Refund PENDING"]
    RP --> RS["Refund SUCCEEDED"]
    RP --> RF["Refund FAILED"]
```

