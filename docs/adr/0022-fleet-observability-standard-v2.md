# ADR 0022: fleet observability standard v2

## Status

Accepted (2026-12-25). Extends [ADR 0014](./0014-adopt-the-fleet-observability-standard.md)
and replaces its deviation "no trace propagation across Kafka".

## Context

ADR 0014 gave every binary telemetry, an HTTP chain and one business counter.
It left traces ending at the outbox write, no database spans, no consumer,
producer or MCP spans, and error texts in logs and spans that could quote a
payload or a stored value.

## Decision

1. **One HTTP chain**, `internal/adapters/httpobs.UseObservability`, on the
   REST, reports, MCP and A2A routers. `/healthz` and `/readyz` are excluded
   from spans, request metrics and request logs. It replaces the
   `adapters/inbound/requestlog` package and adds the active-requests metric.
2. **Postgres.** Every pool is traced by `adapters/outbound/pgtrace` (otelpgx
   with error text removed, the SQLSTATE kept; query parameter values are
   never recorded) and publishes pool statistics. Pools are built after
   `telemetry.Setup`.
3. **Kafka.** The `traceparent` and `tracestate` of the writer are stored in
   the outbox payload envelope (`trace`, omitted when untraced), so no
   migration is needed. The relay starts one producer span per published
   message and sends that span as `traceparent`; a row without a stored
   context is sent with unchanged headers. Each handling attempt of a consumed
   message has a consumer span parented on the message headers, and each
   dead-letter publish has a producer span. Baggage is not persisted.
4. **Agents.** One span per MCP `tools/call` and per A2A skill. Client-chosen
   tool and skill names that are not offered are reported as `unknown`, and
   span status carries no argument text.
5. **No payload or stored values in telemetry.** A payload decode failure
   names the field and JSON kind, never a value (this also shortens the
   `x-dlq-cause` header; the dead letter still holds the original bytes). A
   database error is logged and recorded as its SQLSTATE
   (`application/errdesc`). A message that is not a CloudEvent is logged with
   a fixed reason.

## Consequences

- One trace runs from the request or consumed message through the outbox to the
  consumers of the published event.
- Diagnosing a database failure from a log line needs the SQLSTATE and the
  server's own log.
- Rows written before this change publish without a trace.
- The `exceptions` micro-frontend is static nginx: it has no browser RUM.
