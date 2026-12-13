---
id: introduction
title: Introduction
sidebar_label: Introduction
sidebar_position: 1
---

# Exception Management

`exception-management` is the bounded context that owns **Problem Solve**: the place where the
anomaly facts other contexts already publish become **owned cases**. A missed CPT, a breached
backlog threshold, an at-risk network acknowledgement, a count discrepancy, a diverted package, an
unexpected return — each is a *fact* on a Kafka topic. This context consumes those facts, opens
exactly one case per problem, and runs the case through triage, assignment, an SLA clock and
resolution with a recorded root cause. It is a **WES-tier Supporting** context: it never fixes the
anomaly itself; it makes sure no anomaly is invisible, unowned or unmeasured.

- Cases are opened from consumed facts ([ADR 0001](/docs/adr/0001-exception-management-bounded-context))
  — and, in the narrow operator lane, by a person through `POST /exceptions` under a manual source
  type with the operator recorded ([ADR 0017](/docs/adr/0017-manual-case-opening-narrow-lane), *Proposed*).
- Operators triage, assign and resolve over REST; every accepted transition records its actor.
- A versioned `ExceptionPolicy` per source type sets severity, queue, SLA minutes and an optional
  **auto-resolve** rule (for example: an `OrderRepromised` fact closes the `TaskCPTMissed` case of
  the same work unit within its window).
- A bounded sweeper flags SLA breaches (`ExceptionEscalated`) without ever blocking work.
- Case facts leave through a transactional outbox as CloudEvents 1.0; the
  [event catalogue](/docs/api-reference/events) is the summary.
- A **read-only** MCP server (`cmd/mcp`, default off in the chart) exposes the caseload to
  warehouse-ops-agent — see [MCP tools](/docs/mcp/tools).

## Where it sits

It consumes seventeen case sources across nine sibling topics, two held-stock closing facts and one correlation fact
(`OrderRepromised`), and publishes
its own case lifecycle on `warehouse.exception-management.events`:

```mermaid
flowchart LR
  subgraph producers["Producers (facts)"]
    FE["fulfillment-execution"]
    WP["work-planning"]
    NF["network-fulfillment"]
    INV["inventory-storage"]
    RET["returns-processing"]
    IR["inbound-receiving"]
    YM["yard-management"]
    DS["dock-scheduling"]
    OS["outbound-shipping"]
    OM["order-management"]
  end
  EM["exception-management\n(Problem Solve)"]
  OA["warehouse-ops-agent\n(roadmap)"]
  FE --> EM
  WP --> EM
  NF --> EM
  INV --> EM
  RET --> EM
  IR --> EM
  YM --> EM
  DS --> EM
  OS --> EM
  OM -- "correlation only" --> EM
  EM -- "read-only MCP" --> OA
```

The full consumed/published tables are on the [event catalogue](/docs/api-reference/events); the
field-level detail is on [Domain events](/docs/ddd/domain-events).

## Explore

- Why this context exists: [Business context](/docs/business-context/domain-vision) and
  [the Problem Solve lifecycle](/docs/business-context/problem-solve).
- How it is built: [Architecture](/docs/overview/architecture).
- Run it: [Quickstart](/docs/overview/quickstart), then
  [Configuration](/docs/operations/configuration) and [Runbook](/docs/operations/runbook).
- The modelling pack: [ubiquitous language](/docs/ddd/ubiquitous-language),
  [bounded context canvas](/docs/ddd/bounded-context-canvas),
  [aggregate design canvas](/docs/ddd/aggregate-design-canvas) and the rest of the
  [DDD artifacts](/docs/ddd/ddd-artifacts).
- Decisions, in order: the [ADR index](/docs/adr).

:::note[Disclaimer]
This project is a domain-driven design study. It is not associated with, endorsed by or affiliated with any company, and it uses no company's code, data, logos or trademarks. All names, figures and examples are illustrative or synthetic.
:::
