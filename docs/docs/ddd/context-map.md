---
id: context-map
title: Context map
sidebar_label: Context map
sidebar_position: 13
description: The exception-management context map — eleven upstream producers over twelve consumer groups (the inventory topic is read by two), the conformist stance, downstream readers, and the two planned edges.
---

# Context map

```mermaid
flowchart TB
    FE["fulfillment-execution<br/>TaskCPTMissed, PackageDiverted,<br/>WeightDiscrepancyDetected"]
    WP["work-planning<br/>BacklogThresholdBreached"]
    NF["network-fulfillment<br/>AcknowledgementDeadlineAtRisk,<br/>OrphanedHoldCancelled"]
    OM["order-management<br/>OrderRepromised (correlation only)"]
    RP["returns-processing<br/>UnexpectedReturnReceived"]
    IS["inventory-storage<br/>DiscrepancyDetected, ItemUnlocated,<br/>StagedHoldShortfall, StockHeld, StockReleased,<br/>StockDispositioned"]
    YM["yard-management<br/>VisitRejected, SealExceptionRaised,<br/>TrailerDwellExceeded, YardCheckClosed"]
    DS["dock-scheduling<br/>DockAppointmentNoShow"]
    IR["inbound-receiving<br/>CartonDiscrepancyRaised"]
    OS["outbound-shipping<br/>PackageMissedLoad"]
    EM["exception-management"]
    AG(["warehouse-ops-agent<br/>(read-only MCP)"])
    CON(["console + operators<br/>(REST reads)"])

    FE --> EM
    WP --> EM
    NF --> EM
    OM --> EM
    RP --> EM
    IS --> EM
    YM --> EM
    DS --> EM
    IR --> EM
    OS --> EM
    EM --> AG
    EM --> CON

    WM["workforce-management<br/>PathUnderstaffed"]
    NIP["network-inventory-planning<br/>TransferStuckDetected"]
    WM -.->|planned| EM
    NIP -.->|planned| EM
```

## Upstream edges (all Conformist, us downstream)

The pattern is uniform on purpose: exception-management replicates no
producer state, keeps only per-case frozen payloads, and restates each
producer's payload in its own `apis/asyncapi.yaml` (ADR 0003). There is no
live REST or MCP call to a sibling at request time, ever.

| Producer | Topic | Types consumed | Consumer group env | Status |
| --- | --- | --- | --- | --- |
| fulfillment-execution | `warehouse.fulfillment.events` | `task.TaskCPTMissed`, `package.PackageDiverted`, `package.WeightDiscrepancyDetected` | `FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP` | Live: `TaskCPTMissed` verified on the producer's contract; the two package types were promoted to the integration topic by the producer's PR #234 (merged 2026-10-21) |
| work-planning | `warehouse.work-planning.events` | `workpool.BacklogThresholdBreached` | `WORK_PLANNING_EXCEPTIONS_CONSUMER_GROUP` | Live (verified) |
| network-fulfillment | `warehouse.network-fulfillment.events` | `networkorder.AcknowledgementDeadlineAtRisk`, `networkorder.OrphanedHoldCancelled` | `NETWORK_FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP` | Live (verified) |
| order-management | `warehouse.order-management.events` | `order.OrderRepromised` — correlation only, never a case source | `ORDER_CORRELATION_CONSUMER_GROUP` | Live (verified) |
| returns-processing | `warehouse.returns-processing.events` | `returnreceipt.UnexpectedReturnReceived` | `RETURNS_EXCEPTIONS_CONSUMER_GROUP` | Live: the producer shipped (its develop publishes the type) |
| inbound-receiving | `warehouse.inbound-receiving.events` | `receipt.CartonDiscrepancyRaised` | `CARTON_DISCREPANCY_CONSUMER_GROUP` | Live: routed by kind (ADR 0006) |
| inventory-storage | `warehouse.inventory.events` | `bin.DiscrepancyDetected`, `stock.ItemUnlocated`, `stock.StagedHoldShortfall` (ADR 0018) | `INVENTORY_EXCEPTIONS_CONSUMER_GROUP` | Live: promoted by the producer's PR #239 (merged 2026-10-21) |
| inventory-storage (held stock) | `warehouse.inventory.events` | `stock.StockHeld` (opens), `stock.StockReleased`, `stock.StockDispositioned` (close) | `HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP` | Live: one case per held unit, auto-resolved on disposition/release; REWORK keeps the case open (ADR 0012, pinned to inventory-storage ADR 0052) |
| asrs-control | `warehouse.asrs-control.events` | `positionblock.StoragePositionBlocked` (opens), `positionblock.StoragePositionUnblocked` (closes) | `ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP` | ADR 0020 |
| yard-management | `warehouse.yard-management.events` | `yardvisit.VisitRejected`, `trailer.SealExceptionRaised`, `trailer.TrailerDwellExceeded`, `yardcheck.YardCheckClosed` | `YARD_MANAGEMENT_EXCEPTIONS_CONSUMER_GROUP` | Pinned consumer-first from the producer's contract (ADR 0010); one case per discrepancy of a yard check |
| dock-scheduling | `warehouse.dock-scheduling.events` | `dockappointment.DockAppointmentNoShow` | `DOCK_SCHEDULING_EXCEPTIONS_CONSUMER_GROUP` | Pinned consumer-first from the producer's contract (ADR 0010) |
| outbound-shipping | `warehouse.outbound-shipping.events` | `shippingpackage.PackageMissedLoad` | `OUTBOUND_SHIPPING_EXCEPTIONS_CONSUMER_GROUP` | Live: one problem-solve case per missed package (ADR 0011) |
| material-flow-control | `warehouse.material-flow-control.events` | `containertrack.ContainerSentToClarification`, `transportorder.TransportFailed` | `MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP` | Opt-in (`MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE`, default off): one HIGH case per held container, one MEDIUM case per failed transport order for `SUBSYSTEM_FAULT`/`TIMEOUT` (ADR 0016) |

ADR 0003/0004 still describe the inventory and package types as "pending
the producer's promotion PR"; those promotions have since merged — the ADR
bodies are immutable, this table is the current truth.

## Downstream edges (us upstream)

| Consumer | Channel | Relationship | Status |
| --- | --- | --- | --- |
| warehouse-ops-agent | read-only MCP (`cmd/mcp`, `:8090`) | Open Host Service | Built |
| Console / operators | REST reads (`GET /exceptions*`, `GET /exception-policies`) | Open Host Service | Built |
| Any fleet consumer | `warehouse.exception-management.events` | Published Language (CloudEvents catalogue, ADR 0004) | Built; no known external consumer yet |
| This service's own projector | `warehouse.exception-management.analytics` | Internal | Built (`cmd/exceptions-projector`, ADR 0013) |

## Planned, not built

- workforce-management `PathUnderstaffed` and network-inventory-planning
  `TransferStuckDetected`: analytics-topic-only today; a promotion PR on
  the producer side is the precondition (dashed edges above).
- Associate paging, labor-cost correlation: excluded from v1 by ADR 0001. Manual case creation
  was excluded too; [ADR 0017](/docs/adr/0017-manual-case-opening-narrow-lane) (*Proposed*) proposes a narrow operator lane.

## Team relationships

One team owns the whole context (single repo, single deployable pair
`cmd/api` + `cmd/mcp`). Upstream contracts are verified per producer
against the producer's own `apis/asyncapi.yaml`; changes arrive as fleet
PRs, not negotiation.
