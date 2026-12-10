# Idempotency in PayFlow

PayFlow uses an `Idempotency-Key` header to let clients safely retry payment requests without creating duplicate payments.

---

## The `Idempotency-Key` header

| Property | Value |
|---|---|
| Header name | `Idempotency-Key` |
| Required | Yes |
| Recommended max length | 255 characters (see [Limits](#known-limits)) |

If the header is missing, the API returns `400 Bad Request`:

```json
{ "error": "missing Idempotency-Key header" }
```

The key is an opaque string chosen by the client. Use a value that is unique to the payment attempt, such as a UUID generated before the first request.

---

## Behaviour by scenario

### Same key, same payload — replay

Submitting the same key a second time returns the original payment. No new payment is created.

The response status is `201 Created`, identical to the first response. The response body contains the same payment object that was returned the first time.

### Same key, different payload — conflict _(planned)_

Submitting the same key with a different amount or currency is not currently detected. The API returns the original payment silently.

The intended behaviour — once payload hashing is implemented — is `409 Conflict`. Do not rely on the absence of a conflict error as confirmation that the payload matched.

### Different keys

Each unique key creates an independent payment. Keys are not scoped per client or per session; they are global across all requests.

---

## Concurrent requests with the same key

When two or more requests arrive simultaneously with the same `Idempotency-Key`, PostgreSQL arbitrates the outcome:

1. All concurrent requests pass the initial existence check and each attempts to insert an `idempotency_keys` row.
2. PostgreSQL's primary-key constraint on `idempotency_keys.idempotency_key` allows exactly one insert to succeed. The winning transaction commits the payment, its outbox event, and the idempotency record atomically.
3. Each losing transaction receives a `23505` unique-violation error. It rolls back its own work, then reads the winning payment from the database and returns it.

**Result:** exactly one payment is created. All concurrent callers receive the same payment ID and the same response.

This guarantee is verified by `TestCreatePayment_IdempotentConcurrency` (100 goroutines, one key → all return the same payment ID, one `payments` row, one `outbox_events` row).

---

## Recovering a lost HTTP response

If the network drops after the server commits but before the response reaches the client, retrying with the same `Idempotency-Key` is safe. The server finds the existing idempotency record and returns the stored payment. No second payment is created.

This works because all three writes — the payment row, the outbox event, and the idempotency record — are committed in a single PostgreSQL transaction. A crash before commit leaves no trace; a crash after commit is recovered by the client retry.

---

## Redis caching layer

PayFlow uses Redis as a read-through cache to accelerate idempotency lookups. The cache stores a mapping from `payflow:idempotency:<key>` to the payment ID, with a 24-hour TTL.

**PostgreSQL is always authoritative.** Redis is an optimisation only.

The lookup sequence on each request:

1. If Redis returns a payment ID, the server fetches the payment from PostgreSQL to confirm it exists. A cache hit that points to a missing row (stale entry) falls through to the PostgreSQL idempotency table.
2. If Redis is unavailable or returns an error (other than a cache miss), the server logs a warning and continues directly to PostgreSQL. Payment creation is not blocked by Redis unavailability.
3. After a new payment commits, the server writes the mapping to Redis. This write is best-effort; a failure only loses the cache entry for that key until the next successful write.

---

## Limitations

| Limit | Detail |
|---|---|
| **Key length** | No length validation is enforced at the handler. A key longer than 255 characters reaches the `VARCHAR(255)` database column and returns `500 Internal Server Error` instead of `400 Bad Request`. |
| **Replay status code** | Replays return `201 Created`, the same as the first response. There is no `200 OK` to distinguish a replay from a first creation. |
| **No payload comparison** | Same key with a different payload silently returns the original payment (see [above](#same-key-different-payload--conflict-planned)). |
| **Keys are global** | There is no per-client or per-tenant key scoping. A key collision between two different callers would cause one to receive the other's payment. Choose keys that are globally unique. |
| **No expiry or cleanup** | Idempotency key records and outbox event rows are never deleted or expired. Database growth is unbounded over time. |
| **Redis TTL** | Cache entries expire after 24 hours. After expiry, the next request falls back to PostgreSQL, which remains authoritative and returns the correct payment. |

---

## Worked example

**First request — creates the payment:**

```bash
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-acme-7291" \
  -d '{"amount": 5000, "currency": "INR"}'
```

Response `201 Created`:

```json
{
  "ID": "a1b2c3d4-...",
  "Amount": 5000,
  "Currency": "INR",
  "Status": "PENDING",
  "CreatedAt": "2026-12-10T09:00:00Z"
}
```

**Retry with the same key — returns the same payment, no duplicate created:**

```bash
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-acme-7291" \
  -d '{"amount": 5000, "currency": "INR"}'
```

Response `201 Created` — identical payment object, same ID.

---

## Implementation references

| Component | Location |
|---|---|
| Header check | [internal/handlers/payment.go:40–44](../internal/handlers/payment.go#L40) |
| Idempotency DB lookup and race handling | [internal/service/payment_service.go:66–201](../internal/service/payment_service.go#L66) |
| Idempotency table (schema) | [migrations/000002_create_idempotency_keys_table.up.sql](../migrations/000002_create_idempotency_keys_table.up.sql) |
| Redis cache | [internal/cache/payment_cache.go](../internal/cache/payment_cache.go) |
| Concurrency integration test | [internal/service/payment_service_test.go:58–164](../internal/service/payment_service_test.go#L58) |
