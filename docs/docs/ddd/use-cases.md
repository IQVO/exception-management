---
id: use-cases
title: Use cases
sidebar_label: Use cases
sidebar_position: 1
---

# Use cases

The application layer (`internal/application/usecases`) is thin: each use
case enforces one cross-aggregate rule, loads what it needs through the
ports, saves inside one unit of work and returns the events for the outbox.
Fifteen use cases are listed below, plus two thin wrappers that claim the
CloudEvents id before calling one of them (`ConsumeFact` and
`ConsumeCorrelation`, `consume_fact.go`). The only use case that creates a case
from REST is the narrow operator lane `OpenManualException` ([ADR 0017](/docs/adr/0017-manual-case-opening-narrow-lane), *Proposed*); none
reopens a resolved case.

## Consumer-driven use cases

### 1. `OpenOrTouchException` (`open_or_touch.go`)

The heart of the context. One consumed exception-class fact (a
`TaskCPTMissed`, a `BacklogThresholdBreached`, an at-risk acknowledgement,
an orphaned hold, a count discrepancy, an unlocated stock item, a diverted
package, a weight discrepancy, an unexpected return, a `StockHeld`, a
rejected yard visit, a trailer seal exception, a trailer dwell, a dock
appointment no-show, a missed load) becomes either:

- **Open** — first occurrence of the dedup key: the case is created under
  the current policy version for the source type (severity, queue,
  `sla_minutes`), with a frozen deep copy of the fact's `data` and the
  CloudEvents `id` that opened it. Raises `ExceptionOpened`.
- **Touch** — the key already has an open case: occurrence + 1,
  `lastSeenAt` advanced, one TOUCHED audit entry, no event.
- **Touch on a resolved case** — a fact arriving after RESOLUTION still
  counts (occurrence + 1) but NEVER reopens the case.
- **Separate decision** (ADR 0018) — a `StagedHoldShortfall` is one decision
  per hold: its touch of an open case records the arriving payload (the
  latest quantities), and when the line's latest case is RESOLVED it opens a
  new case instead of touching the resolved one.
- **Escalating fact** (ADR 0019) — an `AcknowledgementDeadlineAtRisk` with
  `phase: OVERDUE` also sets the escalated flag and raises
  `ExceptionEscalated`, once per case, saved as its own version in the same
  transaction. If the latest case was resolved strictly before the fact's
  `acknowledgeBy`, a NEW case opens (already escalated) beside it; resolved
  at or after it, the resolved case is only touched. `APPROACHING`, an
  absent or unknown phase never escalate and never clear the flag.

The CloudEvents `id` is claimed in the same transaction as the effect; a
replayed id is a no-op that still commits the offset. A source type with no
declared policy is WARN + commit-past (a config gap, not the message's
fault); a `TaskCPTMissed` arriving before its producer's topic exists is
the reader's internal retry, never unreadiness.

### 2. `AutoResolveOnCorrelation` (`auto_resolve.go`)

One consumed `OrderRepromised` closes the matching open case when the
policy of its source type carries an auto-resolve rule:

- reverses the case's source `order_ref` with `shared.ParseWorkUnitRef`
  (`{order_id}-line-{line_no}`) and compares the ORDER id — the correlation
  is order-level, the line number is ignored (`OrderRepromised` carries no
  line);
- the window edge is inclusive: `now <= lastSeenAt + withinMinutes`;
- a match records the rule id, the correlated fact's full type and id, and
  raises `ExceptionAutoResolved`;
- a mismatch is a silent no-op (the case stays open — fails soft, never
  errors the consumer). The rule id carries the derived deterministic form
  `<sourceType>-><onType>`.

`OrderRepromised` is never a case source; it opens nothing.

### 3. `SweepSLABreaches` (`sweep_sla.go`)

A bounded ticker (default once a minute, `SLA_SWEEP_INTERVAL`) passes `now`
to the pure `BreachesAt`: every open case past its `slaDueAt` that has not
been flagged gets the escalated flag and raises `ExceptionEscalated`
exactly once (a case a source already escalated, ADR 0019, is skipped). The sweeper reports facts; it never blocks work.

### 4. `OpenCartonDiscrepancy` (`carton_discrepancy.go`)

One consumed `CartonDiscrepancyRaised` becomes one routed case per
`(receipt_id, sscc or "-", kind)`. It builds the `Fact` and calls
`ConsumeFact`, so the claim and the open-or-touch of use case 1 apply
unchanged. The only added decision is the policy source type: `UnlabelledCarton` and
`CartonOverLimit` route to `...CartonDiscrepancyRaised#receiving-lead`, every other kind
(unknown kinds included) to `...#problem-solve` (ADR 0006).

### 5. `OpenYardCheckDiscrepancies` (`yard_check.go`)

One consumed `YardCheckClosed` carries a list of discrepancies. This use
case claims the CloudEvents id ONCE and opens or touches one case per
discrepancy in the same unit of work (dedup subject: yard check id, kind,
location and trailer id, unit number or `-`), so a rollback never leaves half of
a check opened. A check with no discrepancies claims the id and opens
nothing. `ConsumeFact` cannot serve here because it claims per fact (ADR 0010).

### 6. `AutoResolveHeldStock` (`held_stock.go`)

The closing half of the held-stock cases (ADR 0012). A consumed
`StockReleased`, or a `StockDispositioned` of `RELEASE`, `RETURN_TO_VENDOR` or
`SCRAP`, auto-resolves the open case of that held unit (dedup key
`StockHeld`, held unit id, no site) with the outcome in the resolution note
and raises `ExceptionAutoResolved`. A `REWORK` disposition keeps the unit held, so it only
touches the case. A unit this service never opened a case for, or a case
already resolved, is a no-op that still commits the claim; a disposition outside
the pinned set is `ErrUnknownDisposition` (WARN, commit past). No
policy rule is consulted: the close is definitional.

## REST command use cases

### 7. `TriageException` (`commands.go`)

`POST /exceptions/{caseId}/triage-decisions` with `{severity, queue}`: sets or
changes severity and queue, records the operator as actor. Raises
`ExceptionTriaged`. Rejected with `409 case-already-resolved` on a terminal
case.

### 8. `AssignException`

`POST /exceptions/{caseId}/assignments` with `{assignee}`: gives the case an
owner; reassignment is allowed while unresolved. Raises
`ExceptionAssigned`.

### 9. `ResolveException`

`POST /exceptions/{caseId}/resolutions` with `{resolutionCode, rootCause,
note?}`: the terminal transition. `resolutionCode` and `rootCause` are codes
(`^[A-Z0-9_]+$`, at most 64 characters, per `apis/openapi.yaml`); the REST
adapter and the aggregate behind the use case both refuse anything else
(`ErrInvalidResolutionCode`, `ErrInvalidRootCause`, `400 invalid-resolution`).
Only a manual resolution is checked: an auto-resolution records the rule's
code and the correlated CloudEvents type as its root cause. Raises
`ExceptionResolved`. Any later
command on the case is a `409 case-already-resolved` (`ErrCaseClosed`).

### 10. `DeclareExceptionPolicy` (`declare_policy.go`)

`PUT /exception-policies/{sourceType}`: appends the next version of the
handling policy (severity, queue, `slaMinutes`, optional
`autoResolve{onType, withinMinutes}`). The receiver is never mutated;
history is append-only. Raises `ExceptionPolicyDeclared`. A redeclare
racing another writer of the same next version is
`409 concurrent-modification`.

### 15. `OpenManualException` (`open_manual.go`)

`POST /exceptions` with `{sourceType, sourceSubject, siteId?, note, payload?}` and a required
`X-Actor`: an operator opens a case by hand ([ADR 0017](/docs/adr/0017-manual-case-opening-narrow-lane), *Proposed*). The source type must be on the
manual allow-list (`ManualSourceTypes`; `422 manual-source-type-not-allowed` otherwise, so a
person never forges a producer's fact) and have a declared policy (`422 policy-undeclared`).
The `Idempotency-Key` seeds the `source_event_id`, so a retry replays the case. A case that
already owns the dedup key (open or resolved) is never touched: `409 exception-already-open`.
`exceptioncase.OpenManual` records the operator on the `OPENED` audit entry and on
`ExceptionOpened` (`actor`); the frozen payload carries `{manual: true, opened_by, note}`. Counted
on the Tier 2 counter like a consumed fact.

## Read use cases

### 11. `ListOpenExceptions` (`reads.go`)

`GET /exceptions` — the operator listing. Despite the historical name
(inherited from the guide's "open cases" view), the contract is: every case
matching the filters, whatever its status, unless a `status` filter names
one (resolve activity is part of the record). Filters: `status`, `queue`,
`site`, `sourceType`. REST answers one keyset page, `{items, nextCursor}`
(`limit` 1–500, default 100, ordered by opened-at then case id, newest first);
the use case's `Page` serves it and its `Execute` walks every page for the
`list_open_exceptions` MCP tool and the A2A skill, which return complete data.

### 12. `GetException`

`GET /exceptions/{caseId}` — the whole case: dedup identity, status,
severity, queue, occurrence count, escalated flag, assignee, the SLA clock,
the frozen `sourcePayload`, the resolution (and the auto-resolve evidence
when it closed itself) and the audit trail. Also behind `get_exception`.

### 13. `ListExceptionPolicies`

`GET /exception-policies` — the latest version per source type, ordered by
source type, one keyset page at a time (`{items, nextCursor}`). Its `Execute`
walks every page for `get_exception_policies` and the A2A skill.

### 14. `GetSLAReport`

The MCP `get_sla_report` view of the open caseload: `openCases`,
`breached` (open past `slaDueAt`), `escalated`, and the open counts
`bySeverity` and `byQueue`, stamped `generatedAt`.

## Read models

All reads project the `exception_cases` table directly (the case row IS
the snapshot — migration 0001 deliberately has no separate read-model
tables: the case freezes its own evidence, ADR 0003). `internal/application/views`
holds the wire DTOs; no aggregate type leaks past the application layer.

### `AutoResolveOnClosingFact` (`close_on_fact.go`, ADR 0020)

One consumed closing fact (`StoragePositionUnblocked`) auto-resolves the
case its subject owns (`StoragePositionBlocked`, block id): the close is
definitional, the rule id is `<case type>-><closing type>`, and the
CloudEvents id is claimed in the same transaction. No case = no-match: the
claim commits, nothing is opened (an Unblocked that overtook its Blocked
leaves no phantom case; the consumer logs it at INFO). A case already
resolved is a duplicate.
