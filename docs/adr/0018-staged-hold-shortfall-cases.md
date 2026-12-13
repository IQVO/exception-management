# ADR 0018: a receiving-hold shortfall opens a case per receipt line

- Status: Accepted (2026-12-13)

## Context

inventory-storage raises `com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall`
(its ADR 0058) when an inbound-receiving hold names more Good units than are
still staged for the SKU and owner. The staged units moved into held stock
(`StockHeld`, already a case here per ADR 0012); the rest was already stowed
or never staged and is NOT held. A person must decide what to do with it, and
nobody owns that decision today (the producer declared the type with
`x-no-consumer-reason`).

Contract (restated per ADR 0003; read from `inventory-storage@origin/develop:apis/asyncapi.yaml`,
pinned in `internal/adapters/inbound/kafka/testdata/inventory-storage.asyncapi.yaml`):
topic `warehouse.inventory.events`, source `/warehouse/inventory-storage`,
subject = Kafka key = the SKU. `data` requires `sku, reason (QC_PENDING |
SUSPECT), receipt_id, asn_number, line_no, requested_quantity, moved_quantity,
shortfall_quantity, at`; `owner_ref` and `held_unit_id` are optional.

## Decision

1. The inventory exceptions consumer (`INVENTORY_EXCEPTIONS_CONSUMER_GROUP`,
   no new group) routes the type to the shared open-or-touch use case.
2. The dedup key is (type, `<receipt_id>/<line_no>`, empty site). A shortfall
   belongs to the held receipt line, not to the SKU: one SKU can fall short
   on several lines, and each is one decision. A repeated shortfall of the
   same line touches the open case.
3. A payload with no `receipt_id` or no positive `line_no` cannot be keyed:
   it is poison and goes to `warehouse.inventory.events.dlq`. Unknown fields
   are ignored.
4. Migration 0008 declares policy version 1: MEDIUM, queue `inventory`, 60
   minutes. Operators redeclare through the policy API.

## Consequences

- inventory-storage can drop the type's `x-no-consumer-reason` once this
  merges.
- A shortfall of a line whose case was already resolved touches the resolved
  case (ADR 0002: a resolved case is terminal and never reopens).
