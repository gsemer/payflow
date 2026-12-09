# PayFlow API

PayFlow exposes HTTP endpoints for health checks, readiness checks, payment creation, and Prometheus metrics.

## Base URL

For local development:

```text
http://localhost:8080
```

## 1. Health Check

Checks whether the API process is running.

- **Endpoint:** `GET /health`
- **Success:** `200 OK`
- **Content-Type:** `text/plain`

Response:

```text
OK
```

## 2. Readiness Check

Checks whether the application is ready to serve requests.

- **Endpoint:** `GET /ready`

See the readiness handler implementation for its exact response and status codes.

## 3. Create Payment

Creates a new payment.

- **Endpoint:** `POST /payments`
- **Success:** `201 Created`
- **Content-Type:** `application/json`

### Request headers

| Header | Required | Description |
|---|---|---|
| `Content-Type` | Recommended | `application/json` |
| `Idempotency-Key` | Yes | Unique key used to identify and safely retry a payment request |

### Request body

```json
{
  "amount": 1250,
  "currency": "USD"
}
```

| Field | Type | Validation |
|---|---|---|
| `amount` | integer | Must be greater than zero |
| `currency` | string | Must contain exactly three uppercase characters |

### Example request

```bash
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: payment-request-001" \
  -d '{
    "amount": 1250,
    "currency": "USD"
  }'
```

### Success response

`201 Created`

```json
{
  "ID": "payment-id",
  "Amount": 1250,
  "Currency": "USD",
  "Status": "PENDING",
  "CreatedAt": "2026-12-08T12:00:00Z"
}
```

The response fields reflect the current Go `Payment` model.

### Error response

All errors use the following JSON structure:

```json
{
  "error": "error message"
}
```

| HTTP status | Condition |
|---|---|
| `400 Bad Request` | Missing idempotency key, invalid JSON, or invalid payment fields |
| `405 Method Not Allowed` | Request method is not POST |
| `500 Internal Server Error` | Payment creation fails internally |

## 4. Idempotency

PayFlow uses an `Idempotency-Key` header to prevent duplicate payment creation when clients retry requests.

The intended API contract, incorporating the reviewed changes in PR #23:

| Scenario | Expected behaviour |
|---|---|
| Same key, same payload | Replay the original payment |
| Same key, different payload | `409 Conflict` |
| Concurrent requests with same key | Only one payment should be created |
| Existing legacy idempotency record | Handle without incorrectly reporting a payload conflict |

Request payload comparison should use a canonical representation so that equivalent JSON payloads are treated consistently.

**Implementation status:** These are the target behaviours from PR #23 and must be verified against the merged implementation before being presented as guarantees of the current `main` branch.

## 5. Metrics

Exposes application metrics in Prometheus format.

- **Endpoint:** `GET /metrics`

Useful for monitoring HTTP request metrics and payment creation metrics.

---

For implementation details, see the [PayFlow repository](https://github.com/ravikirankb/payflow).