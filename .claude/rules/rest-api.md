---
paths:
  - "internal/adapters/inbound/http/**"
  - "apis/openapi*.yaml"
  - "apis/openapi/**"
---

# REST API (inbound adapter)

Route -> use case, kept in sync with `apis/openapi.yaml`.

- `GET  /exceptions?status=&queue=&site=&sourceType=` -> `ListOpenExceptions` (200 + `[]`, never 404 on a list)
- `GET  /exceptions/{caseId}`                          -> `GetException`
- `POST /exceptions`                                   -> `OpenManualException` (201 + `Location`; the narrow operator lane of ADR 0017, *Proposed*: manual source types only, `X-Actor` required, 409 `exception-already-open`, 422 `manual-source-type-not-allowed` / `policy-undeclared`)
- `POST /exceptions/{caseId}/triage-decisions`                   -> `TriageException` (200; body `{severity, queue}`)
- `POST /exceptions/{caseId}/assignments`                   -> `AssignException` (200; body `{assignee}`)
- `POST /exceptions/{caseId}/resolutions`                  -> `ResolveException` (200; body `{resolutionCode, rootCause, note}`; 409 `case-already-resolved`)
- `PUT  /exception-policies/{sourceType}`              -> `DeclareExceptionPolicy` (201)
- `GET  /exception-policies`                           -> reads
- `GET  /healthz`, `GET /readyz` (drain gate + Postgres ping + Kafka metadata), `GET /metrics`

Every case comes from a consumed fact (ADR 0001) except the operator lane `POST /exceptions` (ADR 0017, *Proposed*): a manual source type only, the operator recorded, never touching a case. No MCP or A2A tool opens a case.

## Conventions

- Error shape: RFC 7807 `application/problem+json`; problem types are kebab-case and listed in the OpenAPI spec.
- Every POST/PUT requires an `Idempotency-Key` header (middleware before the handler; a replay returns the stored response). The stored answer lives for 24 hours (`repository.IdempotencyTTL`, ADR 0015's 2026-11-22 amendment): past that window the row is invisible to the replay read and is deleted by the hourly purge, so the key is free again. Every problem type declares a replay class (ADR 0015): FINAL answers replay from the store, RETRYABLE ones (`case-not-found`, `concurrent-modification`) are not stored — the key is released and a retry executes again; a 2xx is stored, a 5xx never is.
- A NUL byte in a path is 404, in a body 400 `malformed-request-body` (Postgres rejects U+0000).
- Auth: none. The fleet-wide REST+MCP bearer layer was reverted 2026-09-11; `TestNoAuthMiddlewareReintroduced` keeps it that way.
- No handler calls a sibling context over REST or MCP.
