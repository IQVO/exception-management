# ADR 0019: an overdue acknowledgement escalates its case

- Status: Accepted (2026-12-13)

## Context

network-fulfillment's `AcknowledgementDeadlineAtRisk` now carries `phase`
(its ADR 0040): `APPROACHING` while the order is still NEW within the warning
lead of `acknowledgeBy`, `OVERDUE` once past it. The fact re-fires on every
sweep pass while the condition holds (level-triggered). Today every
emission opens or touches one case per (type, `networkRef`, `siteId`); an
order that went overdue looks the same as one that is only close.

The producer spec says a consumer must ignore an absent `phase` or treat
absence as OVERDUE.

This service's case model (ADR 0002): RESOLVED is terminal, no command
reopens a case, and the partial unique index allows one OPEN case per dedup
key, so a new case may open beside resolved ones. The ESCALATED flag is not
a state: it is set once (raising `ExceptionEscalated`) and never cleared.

## Decision

1. `OVERDUE` escalates: the case the fact opens or touches gets the
   ESCALATED flag and one `ExceptionEscalated`, at once, whatever the SLA
   clock says. The escalation is its own transition, saved in the same unit
   of work as the open or touch (the version guard accepts one bump per
   save). The SLA sweeper skips an already-escalated case.
2. A resolved case is NOT reopened. When the latest case of the key was
   RESOLVED strictly before `acknowledgeBy` it was closed while the risk was
   only approaching, so an `OVERDUE` fact opens a NEW case, already
   escalated. Resolved at or after `acknowledgeBy`, the operator closed it
   knowing it was overdue: the fact only touches it (otherwise every sweep
   pass would open a new case).
3. No de-escalation: an `APPROACHING` fact arriving after an `OVERDUE` one
   (out of order or not) only touches; the flag stays.
4. An absent `phase` (events published before the field existed) and any
   value this build does not know keep today's behaviour: open or touch,
   no escalation. Treating absence as OVERDUE would escalate every
   pre-existing case on replay.
5. An `OVERDUE` fact whose `acknowledgeBy` is not an RFC 3339 instant cannot
   be compared with a resolution: it is poison and is dead-lettered.

## Consequences

- `ExceptionEscalated` may now carry a `slaDueAt` in the future; the schema
  is unchanged and its description says so.
- No new event type, column or migration.
