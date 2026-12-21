# PayFlow API

PayFlow exposes HTTP endpoints for health checks, readiness checks, payment creation, and Prometheus metrics.

## Base URL

For local development:

```text
http://localhost:8080
```

## Endpoint Overview

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | API process health check |
| GET | `/ready` | Database readiness check |
| POST | `/v1/payments` | Create a payment (canonical endpoint) |
| POST | `/payments` | Legacy backward-compatible alias |
| GET | `/metrics` | Prometheus application metrics |

New clients should use `/v1/payments`. The legacy `/payments` endpoint remains available for backward compatibility. Both routes use the same payment handler.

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

Checks whether the API can communicate with PostgreSQL.

- **Endpoint:** `GET /ready`
- **Success:** `200 OK`
- **Failure:** `503 Service Unavailable`
- **Content-Type:** `application/json`

The handler checks database connectivity using `PingContext` with a 2-second timeout.

**Successful response**

HTTP `200 OK`

```json
{
  "status": "ready"
}
```

**Database connectivity failure or timeout**

HTTP `503 Service Unavailable`

```json
{
  "status": "not ready"
}
```

**Example**

```bash
curl -i http://localhost:8080/ready
```

This endpoint is intended for readiness probes and indicates whether the application can access its database dependency.

## 3. Create Payment

Creates a new payment.

- **Endpoint:** `POST /v1/payments`
- **Legacy alias:** `POST /payments`
- **Success:** `201 Created`
- **Content-Type:** `application/json`

Both endpoints use the same handler and provide identical functionality.

### Request Headers

| Header | Required | Description |
|---|---|---|
| `Content-Type` | Recommended | `application/json` |
| `Idempotency-Key` | Yes | Unique key used to identify and safely retry a payment request |

### Request Body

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

Note: Currency validation checks the format, not membership in the ISO 4217 currency-code list.

### Example Request

```bash
curl -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: payment-request-001" \
  -d '{
    "amount": 1250,
    "currency": "USD"
  }'
```

### Success Response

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

## 4. Error Responses

Payment endpoint errors use the following JSON structure:

```json
{
  "error": "error message"
}
```

| HTTP Status | Condition |
|---|---|
| `400 Bad Request` | Missing idempotency key, invalid JSON, or invalid payment fields |
| `405 Method Not Allowed` | Request method is not POST |
| `409 Conflict` | An idempotency key is reused with a different payment payload |
| `500 Internal Server Error` | Payment creation fails internally |

### Example: 409 Conflict

```json
{
  "error": "request hash mismatch for idempotency key"
}
```

## 5. Idempotency

PayFlow uses the `Idempotency-Key` request header to prevent duplicate payment creation when clients retry requests.

The header is mandatory for payment creation.

### Behaviour

| Scenario | HTTP Status | Behaviour |
|---|---|---|
| Same key, same payload | `201 Created` | Returns the original payment |
| Same key, different payload | `409 Conflict` | Rejects the request |
| Concurrent requests with the same key and payload | `201 Created` | Returns the same payment; only one payment is created |
| Existing legacy idempotency record without a request hash | `201 Created` | Replays the original payment |

### Payload Consistency

PayFlow generates a SHA-256 hash from the payment request's amount and currency fields and associates it with the idempotency key.

When a key is reused, the incoming request hash is compared with the stored hash.

- Matching payloads return the original payment.
- Different payloads return `409 Conflict`.

Legacy idempotency records without a stored request hash are replayed without incorrectly reporting a payload conflict.

### Storage and Caching

Idempotency records and request hashes are persisted in PostgreSQL.

Redis is used as a performance optimization. PostgreSQL remains the authoritative data store.

If Redis is unavailable, the service falls back to PostgreSQL for idempotency lookups.

### Example: Idempotency Conflict

**Request**

```http
POST /v1/payments
Content-Type: application/json
Idempotency-Key: payment-order-123
```

```json
{
  "amount": 2500,
  "currency": "USD"
}
```

If the same key was previously used with a different amount or currency, the API returns:

**HTTP 409 Conflict**

```json
{
  "error": "request hash mismatch for idempotency key"
}
```

## 6. Metrics

Exposes application metrics in Prometheus format.

- **Endpoint:** `GET /metrics`

Useful for monitoring HTTP request metrics and payment creation metrics.

The metrics endpoint is intended for Prometheus scraping and application observability.

---

For implementation details, see the [PayFlow repository](https://github.com/ravikirankb/payflow).