# ADR 0017: a person can open a case by hand — the narrow operator lane

- Status: **Proposed (2026-12-13) — the owner must confirm this ADR before release.** ADR 0001 calls manual creation a v2 decision about *who may assert an anomaly*; this ADR is the narrow-lane proposal, implemented in the same PR so the owner can judge a working artifact. Merging the PR does not accept the decision.
- Supersedes: the "Explicitly excluded (v1)" bullet *Manual case creation (`POST /exceptions`)* of ADR 0001 and the consequence *No manual case creation exists anywhere in the model* of ADR 0002 (their bodies stand as the record; each carries a dated amendment pointer here). Amends ADR 0015 (the `POST /exceptions` 405 rows).
- Owner: to be confirmed (see *Open points for the owner*).

## Context

ADR 0001 made every case a fact another context published: "a manual lane
reopens who may assert an anomaly and is a v2 decision". The hot spot that
remains is real: a person standing in the warehouse sees a split pallet or a
mislabelled bin that no producer will ever publish, and `POST /exceptions` is
refused with a permanent `405`. The only way to get that anomaly into the
problem-solve lifecycle (triage, assign, resolve, SLA, analytics) is to ask a
developer to publish a fact.

The question ADR 0001 reserved is who may assert an anomaly. The fleet has no
authentication (decision 2026-09-11; `X-Actor` is a label, ADR 0008), so the
answer cannot be "an authenticated role". It can be *what* may be asserted and
*how it is recorded*.

## Decision

A narrow lane, REST only, that cannot impersonate a producer.

1. **`POST /exceptions` opens a case** (201, `Location: /exceptions/{caseId}`,
   body = the `ExceptionCase`). Body: `{sourceType, sourceSubject, siteId?,
   note, payload?}`. It requires the `Idempotency-Key` (a retry replays,
   ADR 0015) and the `X-Actor` header naming the operator (`system` is
   refused: `400 invalid-actor`).
2. **Manual source types only.** `sourceType` must be on the allow-list
   `usecases.ManualSourceTypes`; today the one entry is
   `com.warehouse.wes.exception-management.exceptioncase.ManualException`,
   a type in this service's own namespace. A producer's type is `422
   manual-source-type-not-allowed`: a person can never forge a fact a
   producer context owns, and the auto-resolve rules, consumers and
   producer-specific routing keep meaning "a producer said so".
3. **The policy is data.** Migration `0008_manual_exception_policy` declares
   version 1 of the manual type's policy (severity, queue, SLA). Without it the
   endpoint answers `422 policy-undeclared`. Operators redeclare through the
   existing policy API (append-only versions, ADR 0002).
4. **The operator is recorded, twice.** `exceptioncase.OpenManual(in, actor)`
   shares `validateOpen` with `Open`; the `OPENED` audit entry and the
   `ExceptionOpened` event carry the operator. The frozen source payload is
   `{"manual": true, "opened_by": <actor>, "note": <note>, "details"?: <payload>}`
   so analytics and consumers can tell a manual case from a fact-driven one.
5. **Never touches a case.** The dedup key (source type, subject, site) spans a
   case's whole life (ADR 0002): when a case — open or resolved — already owns
   the key the answer is `409 exception-already-open` and nothing changes (no
   occurrence bump, no event). The operator acts on that case or names another
   subject. A retry of the same request is the exception: the use case derives
   the `source_event_id` deterministically from the `Idempotency-Key`, so a
   retry whose stored answer was lost replays the case it opened instead of
   conflicting with it.
6. **One event, additive field.** No new type: `ExceptionOpened` gains an
   optional `actor` (string, `system` for a consumed fact, the operator for a
   manual open) on both the integration event and its analytics twin. Additive:
   a consumer that ignores unknown fields is unaffected (the analytics projector
   decodes leniently; `warehouse-console` and `warehouse-ops-agent` read cases
   over REST).
7. **Counted** on the Tier 2 counter (`exception.cases.opened`, ADR 0014):
   `opened` / `replayed`, or `rejected` with the slug as reason.
8. **No MCP, no A2A.** The MCP charter forbids write tools (`governance_test`
   fails the build on a write verb) and A2A is read-only (ADR 0007, ADR 0009).
   An agent that opens cases is a separate decision (an L3 write, its own ADR);
   this one does not make it.

### Problem types (ADR 0015 amendment)

| slug | status | class |
|---|---|---|
| `manual-source-type-not-allowed` | 422 | FINAL |
| `policy-undeclared` | 422 | RETRYABLE |
| `exception-already-open` | 409 | RETRYABLE |
| `invalid-exception` | 400 | FINAL |

Their rationale is in the amendment of ADR 0015, which holds the table the
build checks against the catalogue.

## Risks

- **No auth, so any caller can assert an anomaly.** Mitigated, not removed:
  the allow-list confines a person to a type of their own; `X-Actor` is
  recorded on the audit entry and the event; the payload marker lets analytics
  separate manual from fact-driven cases (a rising manual share is the signal
  to revisit). Anything stronger needs the fleet auth decision to move.
- **Noise.** A free-text lane invites duplicates and junk. The dedup key
  bounds it per `(subject, site)`, the SLA/severity are the policy's (a caller
  cannot choose them), and `409` never inflates an existing case.
- **Consumers of `ExceptionOpened`.** The additive `actor` is tolerated by the
  analytics projector; `warehouse-console` and `warehouse-ops-agent` do not
  consume the event. A consumer with a closed schema would have to accept it.
- **Console.** `warehouse-console`'s `exceptions_mfe` would need a create form;
  that is a follow-up in that repo, not part of this change.

## Open points for the owner

- **Confirm or reject the lane itself** (who may assert an anomaly: anyone who
  can reach the REST API, as a labelled operator).
- **Confirm the placeholders** of migration 0008: severity `MEDIUM`, queue
  `ps-manual`, SLA `120` minutes, and that the queue is staffed.
- **Confirm the allow-list** (one type today) and who may extend it.

## Consequences

- `POST /exceptions` is no longer a 405; `Allow: GET` goes away. Tests,
  `apis/openapi.yaml` (`openException`, replacing `rejectCreateException`
  and its `x-no-event-reason`), the README, the docs and the ubiquitous
  language say so.
- A case may now start without a consumed fact, so "every case is a fact"
  (ADR 0001) becomes "every case is a fact, or an operator's recorded
  assertion under a manual type".
- If the owner rejects the lane the revert is mechanical: remove the route,
  the use case, the migration row and the amendment pointers; no data
  migration is needed beyond deleting the policy row.
