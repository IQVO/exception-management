# ADR 0016: WCS facts open cases — held containers and failed transport orders from material-flow-control

- Status: Proposed (2026-12-04)

## Context

material-flow-control (MFC) is the only door between the warehouse control
tier and the WES. It publishes two facts nobody acts on today
(`x-no-consumer-reason` in its `apis/asyncapi.yaml`): a container held at
clarification is never dispatched until a person resolves it
(`POST /container-tracks/{id}/clarification-resolution`), and a transport
order that ended without reaching its destination. Both are exceptions a
person must own, which is what this service is for (ADR 0001: cases open only
from consumed facts; ADR 0003: the contract is restated and pinned here, no
call to a sibling).

Contract (restated per ADR 0003; read from `material-flow-control@origin/develop:apis/asyncapi.yaml`,
pinned in `internal/adapters/inbound/kafka/testdata/material-flow-control.asyncapi.yaml`),
topic `warehouse.material-flow-control.events`, CloudEvents source
`/warehouse/material-flow-control`, subject = Kafka key:

| type | `data` | enums |
|---|---|---|
| `com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification` | `container_id, reason, detected_at_location, sent_at`; optional `transport_order_id, transport_request_id, scanned_container_id, clarification_point` | `reason`: NO_READ, MISMATCH, CONTAINER_NOT_AT_SOURCE, CONTAINER_NOT_AT_PORT, STORAGE_MAP_MISMATCH, CONTAINER_ON_FAILED_ROBOT |
| `com.warehouse.wes.material-flow-control.transportorder.TransportFailed` | `transport_order_id, transport_request_id, container_id, purpose, reason, failed_at`; optional `subsystem_reason, container_location` | `reason`: CLARIFICATION, SUBSYSTEM_FAULT, CANCELLED, TIMEOUT |

Neither carries a `site_id`: the site part of the dedup key stays empty (the
location codes carry the site prefix).

## Decision

1. **One more consumer, one more group.** `warehouse.material-flow-control.events`
   is read under `MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP` (value
   `exception-management-material-flow-control`), handler map
   `MaterialFlowControlExceptionsHandlers`. Only the two types above are
   acted on; every other MFC type is ignored (the area-restriction types of a
   sibling plan are added to this map later). One goroutine in the existing
   api pod; no pod is added.
2. **Opt-in, default off.** `MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE` is `off`
   (default: the consumer is not started and its group variable is NOT
   required, so an existing deployment boots unchanged; the eleven current
   groups stay mandatory) or `on` (the group variable is then required).
   Any other value stops the boot. The policy migration is additive and inert
   while the mode is off.
3. **ContainerSentToClarification: one case per held container.** Subject
   `container_id`, site empty. An already-held container raises no second
   event (MFC ruling P4-R5), so a repeat is a touch. Policy: HIGH, queue
   `wcs-operations`, SLA 30 minutes.
4. **TransportFailed: a case only for SUBSYSTEM_FAULT and TIMEOUT, one per
   transport order.** Subject `transport_order_id`. `CLARIFICATION` is skipped
   (the clarification fact already opens the case) and `CANCELLED` is skipped
   (a WES-requested cancel is no exception); an unknown future reason is
   skipped too, never a retry loop. Every skip returns nil, is logged and is
   counted on the Tier 2 case counter's rejected path with reasons
   `wcs-transport-failed-clarification-skipped`, `...-cancelled-skipped`,
   `...-unknown-reason-skipped`. Policy: MEDIUM, queue `wcs-operations`, SLA
   60 minutes. A transport retried by the WES takes a new request id under a
   new order id, so each failed order is its own case; the WES-side
   "task is stuck" signal is the fulfillment consumer's business.
5. **Policy rows are DATA.** Migration `0007_wcs_exception_policies` declares
   version 1 of both rows (`ON CONFLICT DO NOTHING`). The queue name and both
   SLAs are PLACEHOLDERS the owner confirms before flipping the mode;
   operators redeclare them through the policy API (append-only versions,
   ADR 0002), which changes only the routing of new cases.
6. **No auto-resolve in v1.** MFC publishes no "clarification resolved" fact;
   a person closes the case through the case API. A later MFC fact and a
   `Rule{onType, withinMinutes}` can add it.
7. **Pinned contract, scoped to the declared types.** MFC's asyncapi is pinned
   in `contracts/pinned.json`; the contract test loops over the two declared
   types and the fields and enums they read, never over the size of MFC's
   catalogue (an added MFC type must not break it). Every MFC asyncapi change
   that touches those two types needs a pin refresh PR here.
8. **Deadlock is out of scope.** MFC neither consumes nor republishes amr's
   `DeadlockDetected`, so the WES cannot see it (W0.5b, blocked on an MFC
   fact). A storage-job failure needs no new fact: it already leaves MFC as
   `TransportFailed`.

## Consequences

- MFC removes `x-no-consumer-reason` on both types in a separate small PR
  after this one merges (catalogue rule: a producer type needs a consumer).
  That change makes the pin stale by exactly those two lines; a refresh PR
  follows.
- An existing deployment is untouched until an operator sets the mode and
  the group. The Helm chart renders the group (not required) but NOT the switch: its render test
  (`charts/exception-management/tests/render_test.sh`) forbids every `*_MODE`
  variable ("this service has no modes"), so turning the mode on needs that
  gate amended in a separate, owner-approved chart change (warehouse-infra
  follow-up); until then the default off is the only reachable state.
- PII: none; ids and location codes only.
