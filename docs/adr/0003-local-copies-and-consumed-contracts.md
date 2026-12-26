# ADR 0003: local copies and the consumed contracts

## Status

Accepted (2026-10-21).

## Context

Every case starts from a fact another context published. The fleet rule
(context-boundaries) forbids a live REST or MCP call between contexts, so
exception-management keeps what it needs from its producers locally, the same
conformist stance as the rest of the fleet. This ADR lists what is consumed,
the local-copy rule and the version / dedup semantics, verified against each
producer's `origin/develop` `apis/asyncapi.yaml` on 2026-10-21 (payloads are
restated in this repo's `apis/asyncapi.yaml`, never imported).

Unlike an event-fed read-model context (e.g. pick-face-replenishment's bin
levels), this service replicates NO producer state. The only local copies are
per-case and per-event:

| local copy | fed by | rule |
|---|---|---|
| the case's frozen source payload | the source fact that opened it | written once at open, never changed, never re-fetched (ADR 0002); amended by ADR 0018: a `StagedHoldShortfall` open case records the latest shortfall's payload |
| the open-case dedup key index | every consumed source fact | exactly one open case per (source type, source subject, site); a repeat touches, never opens |
| the consumed-event id ledger | every consumed message | dedupe on the CloudEvents `id`, claimed in the SAME transaction as the effect |
| policy versions | `PUT /exception-policies/{sourceType}` (local command, not a copy) | append-only versions |

The `OrderRepromised` correlation is not a copy either: it reads this
service's OWN open cases (by the work-unit-ref reversal of the case's source
`order_ref`) and matches `order_id`. No order state is kept.

## Decision

### Consumed contracts

| producer | topic | full type | used for | status |
|---|---|---|---|---|
| fulfillment-execution | `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed` | case source (dedup key subject = task id); `order_ref` feeds the auto-resolve correlation | Verified |
| fulfillment-execution | `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.package.PackageDiverted` | case source (subject = package id) | Pending the producer's promotion PR (analytics-only today) |
| fulfillment-execution | `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.package.WeightDiscrepancyDetected` | case source (subject = package id) | Pending the producer's promotion PR (analytics-only today) |
| wes-work-planning | `warehouse.work-planning.events` | `com.warehouse.wes.work-planning.workpool.BacklogThresholdBreached` | case source (subject = path id; `data` carries only `path_id` by the producer's design) | Verified |
| network-fulfillment | `warehouse.network-fulfillment.events` | `com.warehouse.wes.network-fulfillment.networkorder.AcknowledgementDeadlineAtRisk` | case source (subject = networkRef; siteId feeds the dedup key) | Verified |
| network-fulfillment | `warehouse.network-fulfillment.events` | `com.warehouse.wes.network-fulfillment.networkorder.OrphanedHoldCancelled` | case source (subject = networkRef; siteId feeds the dedup key) | Verified |
| order-management | `warehouse.order-management.events` | `com.warehouse.wes.order-management.order.OrderRepromised` | correlation only — NEVER a case source; the correlated fact of the auto-resolve rule | Verified |
| returns-processing | `warehouse.returns-processing.events` | `com.warehouse.wms.returns-processing.returnreceipt.UnexpectedReturnReceived` | case source (subject = receipt id; site_id feeds the dedup key) | Pinned consumer-first (producer ships in wave 3) |
| inventory-storage | `warehouse.inventory.events` | `com.warehouse.wms.inventory-storage.bin.DiscrepancyDetected` | case source (subject = bin id) | Pending the producer's promotion PR (analytics-only today) |
| inventory-storage | `warehouse.inventory.events` | `com.warehouse.wms.inventory-storage.stock.ItemUnlocated` | case source (subject = stock unit id) | Pending the producer's promotion PR (analytics-only today) |

### Version / dedup semantics

- **No versioned payloads among the sources.** None of the consumed types
  carries a monotonic `version` field, so there is nothing to keep-highest:
  the dedup key alone decides open-vs-touch, and the CloudEvents `id` ledger
  alone decides process-once.
- **Dedupe on the CloudEvents `id`**: the id is claimed in the SAME database
  transaction as the effect (open, touch or auto-resolve); a replayed id is a
  no-op that still commits the Kafka offset.
- **Re-firing sources are by design.** `TaskCPTMissed` re-fires every sweep
  tick, and the network-fulfillment sweeps re-fire while their condition
  holds: every repeat after the first TOUCHES the open case (occurrence + 1,
  `lastSeenAt`), exactly the behaviour ADR 0002 fixes.
- **Correlation window.** The auto-resolve rule counts a correlated fact only
  when it arrives within `within_minutes` of the case's LAST OCCURRENCE and
  its subject matches the case's source through the work-unit formula; a
  mismatch is a silent no-op (the case stays open), never an error.

### Consumer rules

- Dispatch on the FULL `type`; ignore unknown types; skip (WARN, commit past)
  anything that is not a valid CloudEvent.
- Consumer group ids come from env, never string literals at the call site:
  `FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP`, `WORK_PLANNING_EXCEPTIONS_CONSUMER_GROUP`,
  `NETWORK_FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP`, `ORDER_CORRELATION_CONSUMER_GROUP`,
  `RETURNS_EXCEPTIONS_CONSUMER_GROUP`, `INVENTORY_EXCEPTIONS_CONSUMER_GROUP`
  (a missing group env is a boot error).
- Commit the Kafka offset only after the effect and the id claim commit
  (`FetchMessage` + `CommitMessages`).
- Events leave only through the transactional outbox (fleet rule); nothing is
  published from a consumer path directly.

### No live lookup

exception-management has no outbound HTTP or MCP client to a sibling. An
unknown or pending source simply never arrives; its cases never open, and
nothing is faked. The ops-agent reads cases through the read-only MCP surface
and writes nothing.

## Consequences

- Until a promotion PR merges (or returns-processing ships), its types never
  arrive: those edges are dashed `planned / not built` in the docs, never
  simulated.
- Planned, not built (ADR 0001): workforce-management `PathUnderstaffed` and
  network-inventory-planning `TransferStuckDetected` live on analytics topics
  only today; manual case creation, associate paging and labor-cost
  correlation stay excluded from v1.
- Six consumer groups' worth of lag is the cost of keeping this service
  independent of its producers' availability.

## Addendum 2026-11-13: current state

The ten consumed types, the six group variables and "six consumer groups" above are the original set. At `origin/develop`, `apis/asyncapi.yaml` declares 20 consumed types (17 case sources, 2 held-stock closing facts, `OrderRepromised` for correlation), read by eleven consumers each under its own pinned group (`cmd/api/inbound.go`, `buildConsumers`; `consumerGroupEnvs` in `cmd/api/config.go`). ADR 0006 added `CartonDiscrepancyRaised`, ADR 0010 the yard-management and dock-scheduling types, ADR 0011 `PackageMissedLoad`, ADR 0012 `StockHeld`, `StockReleased` and `StockDispositioned` under a second group on the inventory topic. Updated 2026-12-13: `apis/asyncapi.yaml` now declares 25 consumed types from twelve sibling contexts (21 case sources; the held-stock and position-block closing facts `StockReleased`, `StockDispositioned`, `StoragePositionUnblocked`; `OrderRepromised` for correlation), read by twelve consumers under their pinned groups plus the opt-in material-flow-control consumer (ADR 0016) — ADR 0018 added `StagedHoldShortfall`, ADR 0020 asrs-control's `StoragePositionBlocked` and `StoragePositionUnblocked`.
The rows marked "pending the producer's promotion PR" or "producer ships in wave 3" are no longer pending: the producers publish those types on their integration topics (fulfillment-execution `apis/asyncapi.yaml:58,70-71`; inventory-storage `apis/asyncapi.yaml:170-172,205-206`; returns-processing `apis/asyncapi.yaml:112`).

## Addendum 2026-11-15: the dedup subject of TaskCPTMissed is order_ref, not the task id

The first row of the consumed-contracts table says the `TaskCPTMissed` dedup key subject is the **task id**. That sentence is wrong about the shipped behaviour and is superseded here; the table above is left as written. The consumer keys on the payload's `order_ref`, the WES work unit id `{order_id}-line-{line_no}` (`internal/adapters/inbound/kafka/fulfillment_consumer.go`, `taskCPTMissedData` and the `fact(e, d.OrderRef, "")` call in `FulfillmentHandlers`). `task_id`, `task_type` and `cpt` stay in the frozen source payload only. The dedup key is therefore (source type, work unit ref, empty site): one open case per work unit, and every re-fire of the sweep for any task of that work unit touches it. This is the only reading under which the auto-resolve correlation can work: it reverses the case's source `order_ref` and matches the `OrderRepromised` `order_id`, which a task-id subject could never match. The row's other half (`order_ref` feeds the correlation) was already right. This repository's `docs/docs/ddd/domain-events.md` states the work unit as the subject; warehouse-docs' copy of the table still says task id.

## Addendum 2026-12-26: the fulfillment-execution pin follows its develop spec

The pinned copy of fulfillment-execution's `apis/asyncapi.yaml` (`internal/adapters/inbound/kafka/testdata/fulfillment-execution.asyncapi.yaml`) is a byte copy of the producer's `develop` and was refreshed when the producer added `TaskLeaseReleased` to `warehouse.fulfillment.events` (and its analytics twin). The topic now documents fifteen messages; this service still acts on the same three (`TaskCPTMissed`, `PackageDiverted`, `WeightDiscrepancyDetected`). `TaskLeaseReleased` is deliberately ignored: nothing here acts on an equipment stall yet, so the consumer skips it as not ours, with no error and no case. The contract test runs the producer's own example through the real handler to prove it (`fulfillmentIgnored`). The consumed-contracts table above is unchanged.
