# ADR 0001: API Versioning Strategy

- **Status:** Accepted
- **Date:** 2026-12-12
- **Decision:** URL path versioning

## Context

PayFlow currently exposes its payment API through unversioned endpoints, such as:

`POST /payments`

As the platform evolves, changes to request and response contracts may introduce breaking changes for API consumers.

We need a versioning strategy that is explicit, easy to understand, straightforward to implement, and suitable for an open-source learning platform.

## Options considered

### 1. URL path versioning

Example: `/v1/payments`

Advantages:
- Version is immediately visible in the URL.
- Easy to discover, document and test.
- Supports multiple API versions side by side.
- Straightforward to implement using Go's HTTP routing.

Disadvantages:
- Version information becomes part of the URL.
- Multiple versions may require maintaining separate handlers over time.

### 2. Header-based versioning

Example:

`API-Version: 1`

Advantages:
- Keeps URLs independent of version information.
- Separates API versioning from resource paths.

Disadvantages:
- Less visible and discoverable.
- Requires additional header handling and version negotiation.
- Harder to explore manually using a browser or simple HTTP client.

### 3. Unversioned API

Example: `/payments`

Advantages:
- Simplest approach initially.
- No additional routing or version management.

Disadvantages:
- Breaking changes become harder to introduce safely.
- No explicit API contract version for consumers.
- Future migration may become more complicated.

## Decision

PayFlow will use **URL path versioning** for its public API.

The first API version will use the `/v1` prefix.

Examples:

- `POST /v1/payments`

Operational endpoints such as `/health`, `/ready` and `/metrics` will remain unversioned because they are infrastructure-facing endpoints rather than part of the public business API.

The existing `/payments` endpoint will temporarily remain available as a backward-compatible alias to `/v1/payments`.

The versioned endpoint will be the canonical API endpoint and will be used in documentation, examples and future development.

## Versioning policy

A new major API version will be introduced when a change breaks the existing API contract.

Examples include:
- Removing or renaming response fields.
- Changing request field meanings or formats.
- Changing established response semantics or status codes incompatibly.
- Removing or significantly changing existing endpoints.

Backward-compatible additions, such as optional response fields or new endpoints, do not automatically require a new major version.

## Consequences

- API consumers have an explicit and stable version in the URL.
- API documentation and examples will use `/v1`.
- Future breaking changes can be introduced through `/v2` without immediately removing `/v1`.
- Maintaining multiple versions may introduce additional implementation and testing effort.
- The legacy `/payments` alias can be removed in a future change after its deprecation is communicated.

## Implementation follow-up

1. Register `/v1/payments` as the canonical payment endpoint.
2. Keep `/payments` as a backward-compatible alias.
3. Update API documentation and examples.
4. Update automated tests and load-testing scripts.
5. Ensure operational endpoints remain unchanged.