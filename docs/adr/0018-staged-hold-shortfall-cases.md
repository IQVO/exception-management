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
   on several lines. The producer raises one shortfall PER HOLD, and a line
   can be held several times with different quantities, so every shortfall
   is its own decision. The payload has no per-hold identity that is always
   present (`held_unit_id` is absent when nothing moved), so the key stays
   per line, and:
   - a shortfall for a line whose case is OPEN touches it (occurrence + 1)
     and the case records that shortfall's payload, so the operator sees the
     latest quantities, not only the first. This is the one source type whose
     touch refreshes the recorded payload; every other type keeps the payload
     frozen at open (ADR 0002);
   - a shortfall for a line whose latest case is RESOLVED opens a NEW case
     beside it (the supersede mechanism of ADR 0019, here unconditional): a
     resolved case never reopens and never swallows a new decision.
3. A payload with no `receipt_id` or no positive `line_no` cannot be keyed:
   it is poison and goes to `warehouse.inventory.events.dlq`. Unknown fields
   are ignored.
4. Migration 0008 declares policy version 1: MEDIUM, queue `inventory`, 60
   minutes. Operators redeclare through the policy API.

## Consequences

- inventory-storage can drop the type's `x-no-consumer-reason` once this
  merges.
- A line held again after its shortfall case was resolved gets a new case;
  the resolved one keeps its payload and resolution.
- While a case is open, its payload shows the LAST shortfall. Earlier
  shortfalls are counted (the occurrence count, one TOUCHED audit entry each,
  which records who and when, not quantities) but their quantities are not
  retained. A redelivered CloudEvents id is still a no-op (processed_events).
- After a refresh, `sourceEventId` still names the OPENING event while
  `sourcePayload` is a later shortfall's data; `ExceptionOpened` carries the
  first payload, and no event carries a refresh.
