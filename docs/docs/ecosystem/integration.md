---
id: integration
title: Ecosystem integration
sidebar_label: Ecosystem integration
sidebar_position: 1
---

# Ecosystem integration

How exception-management plugs into the warehouse-systems fleet. The one rule that shapes all of
it: **it never calls a sibling context over REST or MCP** — facts in on Kafka, lifecycle out on
Kafka, reads over its own REST/MCP surfaces.

```mermaid
flowchart LR
  subgraph sources["Case sources (consumed facts)"]
    FE["fulfillment-execution\nTaskCPTMissed · PackageDiverted ·\nWeightDiscrepancyDetected"]
    WP["work-planning\nBacklogThresholdBreached"]
    NF["network-fulfillment\nAcknowledgementDeadlineAtRisk ·\nOrphanedHoldCancelled"]
    AC["asrs-control\nStoragePositionBlocked/\nStoragePositionUnblocked (ADR 0020)"]
    IS["inventory-storage\nDiscrepancyDetected ·\nItemUnlocated ·\nStagedHoldShortfall (ADR 0018) ·\nStockHeld/StockReleased/\nStockDispositioned (ADR 0012)"]
    RP["returns-processing\nUnexpectedReturnReceived"]
    IR["inbound-receiving\nCartonDiscrepancyRaised"]
    YM["yard-management\nVisitRejected · SealExceptionRaised ·\nTrailerDwellExceeded · YardCheckClosed"]
    DS["dock-scheduling\nDockAppointmentNoShow"]
    OS["outbound-shipping\nPackageMissedLoad"]
    MFC["material-flow-control (opt-in, ADR 0016)\nContainerSentToClarification ·\nTransportFailed (SUBSYSTEM_FAULT, TIMEOUT)"]
  end
  OM["order-management\nOrderRepromised (correlation only)"]
  EM["exception-management"]
  OA["warehouse-ops-agent\n(roadmap: read-only MCP)"]
  WD["warehouse-docs\n(context page)"]

  FE --> EM
  WP --> EM
  NF --> EM
  IS --> EM
  RP --> EM
  IR --> EM
  YM --> EM
  DS --> EM
  OS --> EM
  MFC --> EM
  OM -.->|auto-resolve window| EM
  EM -->|"warehouse.exception-management.events"| CONS["future consumers (none evidenced)"]
  EM -->|"warehouse.exception-management.analytics"| PRJ["cmd/exceptions-projector\n(analytical DB writer)"]
  EM -.->|"get_sla_report etc."| OA
  WD -.-> EM
```

## Upstream (facts consumed)

Every producer owns its topic and its AsyncAPI; this context verifies the types against the
producers' `origin/develop` before consuming (the pinned table is the
[event catalogue](/docs/api-reference/events)). Notable mechanics:

- **Promoted types**: `PackageDiverted`, `WeightDiscrepancyDetected` (fulfillment-execution,
  PR #234) and `DiscrepancyDetected`, `ItemUnlocated` (inventory-storage, PR #239) were promoted to
  the integration topics for this context.
- **Re-firing sources**: `TaskCPTMissed` re-fires on every sweep tick by design — the dedup key
  makes it one case with a growing `occurrence_count`, and the re-fire keeps `last_seen_at` fresh,
  which the auto-resolve window uses.
- **Held stock (ADR 0012)**: inventory-storage's `StockHeld` opens exactly one case per held unit
  id (the sku/quantity/hold reason/receipt refs freeze on it); `StockDispositioned` and
  `StockReleased` auto-resolve it — a `REWORK` disposition keeps the unit held, so the case stays
  open and the arrival counts as an occurrence. Read under the inventory topic's SECOND consumer
  group (`HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP`), pinned to inventory-storage ADR 0052.
- **Roadmap sources**: workforce-management `PathUnderstaffed` and network-inventory-planning
  `TransferStuckDetected` sit on analytics topics today; consumption starts when the producers
  promote them.

## Downstream (lifecycle published)

`warehouse.exception-management.events` carries the case lifecycle
([catalogue](/docs/api-reference/events)). No consumer of this topic is evidenced today (the analytics
projector reads the separate `warehouse.exception-management.analytics` topic, see
[Observability](/docs/operations/observability#analytics-projector-and-reports)), but the contract is stable and
versioned: a `TeamPerformance`-style context or a warehouse console queue view can subscribe
without this service changing.

## Agent ecosystem

The read-only [MCP tools](/docs/mcp/tools) exist for `warehouse-ops-agent`, whose design keeps it
zero-write: it reads the SLA report and the queues, and an operator (through the console) or a
policy (auto-resolve) does the writing. The agent-side wiring is roadmap.

## Fleet documentation

`warehouse-docs` carries the cross-context narrative (the context map and the
[Core Domain Chart](/docs/ddd/core-domain-chart) mirror it); this site is the per-context
authority. The fleet plan lives in `.hermes/plans/` of the warehouse-systems checkout.
