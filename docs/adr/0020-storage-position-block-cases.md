# ADR 0020: a blocked storage position opens a case; its release closes it

- Status: Accepted (2026-12-13)

## Context

asrs-control raises `com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked` when a PLC report shows a storage map mismatch:
the rack position is taken out of use until an operator releases it
(`POST /asrs/{asrsId}/position-blocks/{blockId}/releases`), which raises
`com.warehouse.wes.asrs-control.positionblock.StoragePositionUnblocked`. Nobody owns a blocked position today; the producer declared both
types with `x-no-consumer-reason` (its operator signal is a gauge).

Contract (restated per ADR 0003; read from `asrs-control@origin/develop:apis/asyncapi.yaml`,
pinned in `internal/adapters/inbound/kafka/testdata/asrs-control.asyncapi.yaml`):
topic `warehouse.asrs-control.events`, source `/warehouse/asrs-control`,
subject = Kafka key = the opaque `block_id`.

| type | `data` (required; optional) |
|---|---|
| `...positionblock.StoragePositionBlocked` | `block_id, asrs_id, storage_job_id, reason, blocked_at` |
| `...positionblock.StoragePositionUnblocked` | `block_id, asrs_id, unblocked_at`; `unblocked_by` |

The rack position never leaves the producer (its invariant 6, ADR 0007).

## Decision

1. A new consumer reads the topic under `ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP`
   (required like every pinned group; chart default
   `exception-management-asrs-control`).
2. The case key is (Blocked type, `block_id`, empty site). The
   position is not published, and a re-block of the same position takes a
   new block id, so each block is its own case.
3. `StoragePositionBlocked` goes through the shared open-or-touch use case;
   migration 0009 declares policy version 1: HIGH, queue `asrs-operations`,
   30 minutes.
4. `StoragePositionUnblocked` goes through `AutoResolveOnClosingFact`: the
   block's case auto-resolves (rule id `<Blocked>-><Unblocked>`, note
   "position unblocked"). The close is definitional, no policy rule.
5. An Unblocked with no case (it overtook its Blocked, or the block predates
   this consumer) opens nothing: the event id is claimed, the offset commits,
   and the consumer logs at INFO — it is not a failure. A later Blocked still
   opens its case. A case already resolved is a duplicate.
6. Either type without `block_id` is poison and is dead-lettered.

## Consequences

- asrs-control can drop both types' `x-no-consumer-reason` once this merges.
- An Unblocked that overtakes its Blocked leaves the late Blocked's case
  open until an operator resolves it; the producer orders both on one key
  (one partition), so this needs a cross-partition replay to happen.
