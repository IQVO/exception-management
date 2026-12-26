---
id: index
title: Architecture decision records
sidebar_label: ADR index
slug: /
---

# Architecture decision records

The decisions of `exception-management`, in the order they were taken. The
ADR bodies are immutable; a changed decision gets a new ADR that supersedes
the old one. The *Status* column is copied from each ADR's own `## Status`
section.

| ADR | Title | Status |
| --- | --- | --- |
| [0001](/docs/adr/0001-exception-management-bounded-context) | exception-management as the owner of the problem-solve lifecycle | Accepted (2026-10-20) |
| [0002](/docs/adr/0002-aggregates-and-policy) | the ExceptionCase and ExceptionPolicy aggregates, their invariants and state machines | Accepted (2026-10-21) |
| [0003](/docs/adr/0003-local-copies-and-consumed-contracts) | local copies and the consumed contracts | Accepted (2026-10-21) |
| [0004](/docs/adr/0004-cloudevents-envelope-and-type-catalogue) | CloudEvents envelope and type catalogue | Accepted (2026-10-21) |
| [0005](/docs/adr/0005-outbox-relay-attempt-cap-and-dlq) | outbox relay — delete-on-publish, attempt cap, dead-letter topic | Accepted (2026-10-21) |
| [0006](/docs/adr/0006-carton-discrepancy-consumer-and-routing) | carton-discrepancy consumer and routing | Accepted (2026-10-24) |
| [0007](/docs/adr/0007-a2a-inbound-adapter) | A2A inbound adapter (read-only third driving adapter) | Accepted (2026-10-29) |
| [0008](/docs/adr/0008-adopt-the-fleet-rest-api-guideline) | Adopt the fleet REST API guideline | Accepted (2026-11-01) |
| [0009](/docs/adr/0009-agent-authority-levels-and-complete-mcp-surface) | Agent authority levels and complete MCP surface | Accepted (2026-11-02) |
| [0010](/docs/adr/0010-yard-exceptions-consumers-and-routing) | yard exceptions consumers and routing | Accepted (2026-11-05); status note: its consequence "the reader retries the join" for a topic that does not exist yet is wrong, see [ADR 0021](/docs/adr/0021-consumers-wait-for-their-topic-before-joining) |
| [0011](/docs/adr/0011-package-missed-load-consumer) | PackageMissedLoad consumer | Accepted (2026-11-06) |
| [0012](/docs/adr/0012-held-stock-exception-cases) | held-stock exception cases — one case per held unit, auto-resolved on disposition | Accepted (2026-11-12) |
| [0013](/docs/adr/0013-analytics-read-side) | the analytics read side — analytics twin topic, projector, analytical database, reports | Accepted (2026-11-14, recorded retroactively; built 2026-10-21) |
| [0014](/docs/adr/0014-adopt-the-fleet-observability-standard) | adopt the fleet observability standard — Tier 1 telemetry in every binary, one Tier 2 counter | Accepted (2026-11-14) |
| [0015](/docs/adr/0015-every-problem-type-has-a-replay-class) | every problem type has a replay class; a retryable refusal is not stored | Accepted (2026-11-20); amended 2026-11-21, 2026-11-22, 2026-12-13 |
| [0016](/docs/adr/0016-wcs-facts-open-cases) | WCS facts open cases — held containers and failed transport orders from material-flow-control | Accepted (2026-12-04) |
| [0017](/docs/adr/0017-manual-case-opening-narrow-lane) | a person can open a case by hand — the narrow operator lane | **Proposed** (2026-12-13); owner confirmation required |
| [0018](/docs/adr/0018-staged-hold-shortfall-cases) | a receiving-hold shortfall opens a case per receipt line | Accepted (2026-12-13) |
| [0019](/docs/adr/0019-overdue-acknowledgement-escalates) | an overdue acknowledgement escalates its case; a case resolved before the deadline is superseded by a new one | Accepted (2026-12-13) |
| [0020](/docs/adr/0020-storage-position-block-cases) | a blocked storage position opens a case keyed by block id; its release auto-resolves it | Accepted (2026-12-13) |
| [0021](/docs/adr/0021-consumers-wait-for-their-topic-before-joining) | the Kafka group consumers wait for their topic to exist before building their reader and joining their group (kafka-go joins inside `NewReader`; a topic missing then is never picked up): metadata poll, 250 ms to 5 s backoff, no upper bound, never creates the topic, `/readyz` unchanged; red-first integration test | Accepted (2026-12-14) |
| [0022](/docs/adr/0022-fleet-observability-standard-v2) | fleet observability standard v2 — one HTTP chain, database spans, trace propagation through the outbox, consumer, producer and MCP spans, no payload values in telemetry | Accepted (2026-12-25) |
