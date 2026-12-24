# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzValidCaseIDMatchesTheContract` | `internal/adapters/inbound/a2a` | FuzzValidCaseIDMatchesTheContract: any string never panics validCaseID, and an accepted id obeys the OpenAPI rule it mirrors: `case-` prefix, 6 to 64 characters, no `/`, no ASCII white space, no control character. |
| `FuzzFindExceptionsArguments` | `internal/adapters/inbound/a2a` | FuzzFindExceptionsArguments: any bytes as the find_exceptions arguments never panic and never reach a 500 (the in-memory store cannot fail): the answer is a list whose count matches its cases, or a 400/404 problem. A NUL in any st |
| `FuzzFindExceptionsAcceptedArgumentsAreClean` | `internal/adapters/inbound/a2a` | FuzzFindExceptionsAcceptedArgumentsAreClean: whatever decodes and passes validation holds no NUL in any argument, no caseId together with a filter, and a status that is empty or in the machine. |
| `FuzzSkillRequestText` | `internal/adapters/inbound/a2a` | FuzzSkillRequestText: any text in the first message part never panics the request parser or the executor body: it is either a skill request (a non-empty skill id) or an in-band 400 problem, and `answer` always returns a reply even |
| `FuzzListOpenExceptionsArguments` | `internal/adapters/inbound/mcp` | FuzzListOpenExceptionsArguments: any filter strings, limit and cursor never panic the tool and never leak an internal error (the in-memory store cannot fail): the answer is a page, or the typed `invalid-query` tool error for a lim |
| `FuzzGetExceptionID` | `internal/adapters/inbound/mcp` | FuzzGetExceptionID: any case id never panics the tool: a blank id is the `invalid-case-id` tool error, anything else on an empty store is the typed `case-not-found`, never an internal error. |
| `FuzzDecodeJSONAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/http` | FuzzDecodeJSONAcceptsOnlyOneJSONValue: any request body either decodes or is rejected; an accepted body is exactly one JSON value (trailing data, including a stray closing bracket, is never accepted). |
| `FuzzIdempotencyRequestKey` | `internal/adapters/inbound/http` | FuzzIdempotencyRequestKey: any Idempotency-Key header value never panics requestKey; a key it accepts is exactly 1 to 128 printable ASCII characters, returned untouched; every other value (empty, too long, a control or non-ASCII b |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumersExceptionManagementEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersExceptionManagementEventData drives every real consumer (real use cases over the in-memory doubles, never-failing fakes, every handled source type declared) with a well-formed CloudEvents 1.0 envelope around ANY data  |
| `FuzzConsumersExceptionManagementRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersExceptionManagementRawMessage: any bytes on a source topic never panic a consumer and are committed past (nil): not-a-CloudEvent is skipped, an unknown type is ignored, and a poison message with no DLQ wired is WARNed |
| `FuzzPagedLimitAndCursor` | `internal/application/usecases` | FuzzPagedLimitAndCursor: any limit and any cursor string either serve a page or fail with ErrInvalidListQuery, nothing else and never a panic; a limit outside 0..500 is always the invalid-query error; with a valid limit, a cursor  |
| `FuzzParseWorkUnitRef` | `internal/domain/shared` | FuzzParseWorkUnitRef: any string never panics the parser; an accepted reference is canonical (it is exactly what FormatWorkUnitRef builds from the parsed parts), has a non-empty order id and a positive line number. |
| `FuzzTextRules` | `internal/domain/shared` | FuzzTextRules: the blank/NUL/code predicates never panic and agree with their definitions on arbitrary bytes. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestConsumeFactDedupeProp` | `internal/application/usecases` | TestConsumeFactDedupeProp feeds random (subject, event id) facts, redeliveries and resolutions through ConsumeFact and checks the dedupe rules against the model: an event id is applied once service-wide, redeliveries are Duplicate |
| `TestPagedWalkVisitsEveryCaseOnceInOrderProp` | `internal/application/usecases` | TestPagedWalkVisitsEveryCaseOnceInOrderProp: following next_cursor from the first page visits exactly the cases matching the filter, once each, newest opened first with the id as tiebreak, however the page size cuts the list and h |
| `TestValidCodeMatchesTheContractPatternProp` | `internal/domain/shared` | TestValidCodeMatchesTheContractPatternProp: ValidCode is exactly the contract's ^[A-Z0-9_]+$ (apis/openapi.yaml), byte-wise, for any string (a trailing newline included: RE2's $ only matches at the end of the text). |
| `TestTextRulesProp` | `internal/domain/shared` | TestTextRulesProp: ValidText is "not blank and no NUL"; blank is empty or only white space; a string with any visible character is never blank, whatever surrounds it. |
| `TestIDAndActorConstructorsProp` | `internal/domain/shared` | TestIDAndActorConstructorsProp: NewID and the actor constructors accept exactly the valid text, keep it untouched, and an actor built by a constructor is always Valid(). |
| `TestDedupKeyProp` | `internal/domain/shared` | TestDedupKeyProp: NewDedupKey accepts exactly (valid type, valid subject, empty-or-non-blank site) and keeps the parts; for keys whose parts hold no U+001F the String() form splits back into the same parts (see PBT.md O-1 for U+00 |
| `TestWorkUnitRefRoundTripProp` | `internal/domain/shared` | TestWorkUnitRefRoundTripProp: ParseWorkUnitRef reverses FormatWorkUnitRef for every order id (including ids that themselves contain "-line-") and every positive line number up to nine digits. |
| `TestCaseStateMachineProp` (+ `...PropCoverage`) | `internal/domain/exceptioncase` | Model-based (wave 2, upgraded): Open/OpenManual, then random Touch, TouchWithPayload, OpenOrTouch, Triage, Assign, Resolve, AutoResolve, Escalate, EscalateOnSourceFact; each refusal is the documented error (`errors.Is`, predicted in rule order) and changes nothing; each acceptance adds exactly the predicted audit entry and the full domain event; every step compares all getters, the snapshot and the pending events; invariant includes `Restore(Snapshot())`. |
| `TestPolicyChainModelProp` (+ `...PropCoverage`) | `internal/domain/exceptionpolicy` | Model-based (wave 2): the append-only version chain (Declare, Redeclare on the current and on an older version, observe); refusals name the first broken rule and yield no policy; history never changes; every version survives Snapshot/Restore; SLADue and the declaration fact match the model. |
| `TestServiceModelProp` (+ `...PropCoverage`) | `internal/application/usecases` | Model-based service test over the in-memory adapters (see below). |
| `TestBreachesAtIsTheSLABoundaryProp` | `internal/domain/exceptioncase` | TestBreachesAtIsTheSLABoundaryProp: the SLA clock breaches exactly at openedAt + sla_minutes (inclusive) and never before, for any open time and budget. |
| `TestOpenValidationProp` | `internal/domain/exceptioncase` | TestOpenValidationProp: Open accepts exactly the inputs that satisfy every invariant: a single broken field is refused with that field's error, and a refused Open yields no case. |
| `TestOpenOrTouchProp` | `internal/domain/exceptioncase` | TestOpenOrTouchProp: a fact for an existing case's key touches it (same case, occurrence + 1, no new event); a fact for another key is refused and changes nothing; no case at all opens one. |
| `TestPolicyVersionsProp` | `internal/domain/exceptionpolicy` | TestPolicyVersionsProp: Declare starts at version 1; every Redeclare returns a NEW policy with version + 1 and the new fields, and leaves the receiver (the history) untouched; every version survives Snapshot/Restore unchanged. |
| `TestPolicyRuleIsDefensivelyCopiedProp` | `internal/domain/exceptionpolicy` | TestPolicyRuleIsDefensivelyCopiedProp: mutating the rule a caller passed in, or the one AutoResolve returns, never changes the policy. |
| `TestDeclareValidationProp` | `internal/domain/exceptionpolicy` | TestDeclareValidationProp: a single broken field is refused with that field's error, a refused Redeclare yields no policy, and a Redeclare for another source type is refused. |
| `TestSLADueProp` | `internal/domain/exceptionpolicy` | TestSLADueProp: SLADue is openedAt + sla_minutes, in UTC, for any open time. |
| `TestRuleMatchesProp` | `internal/domain/exceptionpolicy` | TestRuleMatchesProp: the auto-resolve matcher is exactly "same type AND the case's work-unit reference reverses to the correlated order id AND now <= lastOccurrence + within": the window boundary is inclusive and one nanosecond la |
| `TestNewRuleProp` | `internal/domain/exceptionpolicy` | TestNewRuleProp: a rule needs a full CloudEvents type and a window of at least one minute; whatever it accepts it reports back unchanged. |

## Model-based coverage

Wave 2 (fleet rule section 2). Every package under `internal/domain/*`, plus the use-case layer, sorted into the
rule's classes:

| Package | Class | Test | Notes |
|---|---|---|---|
| `internal/domain/exceptioncase` | A (aggregate `Case`: Touch, TouchWithPayload, OpenOrTouch, Triage, Assign, Resolve, AutoResolve, Escalate, EscalateOnSourceFact; Snapshot/Restore) | `TestCaseStateMachineProp`, `TestCaseStateMachinePropCoverage` | Wave-1 model upgraded: it now predicts the exact error of every refusal (it only checked "some error" for invalid inputs), compares the FULL domain events (actor, severity, queue, assignee, resolution, rule evidence, SLA due) and the full audit entries (actor and UTC instant), covers OpenManual, OpenOrTouch and the variadic AutoResolve note, stamps some commands in a non-UTC zone, draws the exact SLA due instant and one nanosecond before it, writes the identity fields as literals, and has a coverage twin. Stateless props kept: `TestBreachesAtIsTheSLABoundaryProp`, `TestOpenValidationProp` (now also OpenManual's actor rule), `TestOpenOrTouchProp`. |
| `internal/domain/exceptionpolicy` | A (aggregate `Policy`: Declare, Redeclare, append-only versions; Snapshot/Restore) and B (`Rule`: NewRule, Matches, ID) | `TestPolicyChainModelProp`, `TestPolicyChainModelPropCoverage` (A); wave-1 `TestRuleMatchesProp`, `TestNewRuleProp`, `TestSLADueProp`, `TestDeclareValidationProp`, `TestPolicyRuleIsDefensivelyCopiedProp` (B) | New model of the version chain. `TestZeroRuleIsAcceptedButNotRestorableObservationO6` pins O-6. |
| `internal/domain/shared` | B (ids, actors, severity, DedupKey, text/code rules) and D (work-unit parser) | wave-1 `TestValidCodeMatchesTheContractPatternProp`, `TestTextRulesProp`, `TestIDAndActorConstructorsProp`, `TestDedupKeyProp`, `TestWorkUnitRefRoundTripProp`, `FuzzParseWorkUnitRef`, `FuzzTextRules` | No state; wave 1 covers every rule (reference oracle for ValidCode, round trip for the parser). Nothing added. |
| `internal/application/usecases` | A (service) | `TestServiceModelProp`, `TestServiceModelPropCoverage`; wave-1 `TestConsumeFactDedupeProp`, `TestPagedWalkVisitsEveryCaseOnceInOrderProp`, `FuzzPagedLimitAndCursor` | See "Service model" below. |

All model tests use the harness shape of the rule (one method per action, `t.Repeat`, `""` = invariant). The coverage
twins run at rapid's default 100 checks (the way `go test` and gremlins run them) and were run 300 times each with
zero misses (`go test ./<pkg> -run Coverage -count=300`).

### Service model

`TestServiceModelProp` runs the real ConsumeFact, ConsumeCorrelation (AutoResolveOnCorrelation), OpenManualException,
TriageException, AssignException, ResolveException, SweepSLABreaches and DeclareExceptionPolicy over the in-memory
adapters with a moving clock, against a model of cases per dedup key, the current policy per source type and the
set of claimed CloudEvents ids. Its idempotency keys are the two this service has:

- the CloudEvents `id` of a consumed fact or correlation (one namespace, the `processed_events` claim): a `redeliver`
  action re-sends the previous fact unchanged; the answer is `duplicate`, nothing changes and nothing is published;
- the Idempotency-Key of a manual open (ADR 0017): a `retryManual` action re-sends the previous request; the answer is
  the same case (same id) and nothing is published, while another key on the same subject is `ErrExceptionAlreadyOpen`.

Every published fact goes through the real outbox encoder (`internal/adapters/outbound/kafka.Encode`, both twins) and
`cloudevents.Decode`; the model predicts the exact list of `(type, subject)` on the wire (count and order), with the
type written out in full (`com.warehouse.wes.exception-management.<entity>.<Event>`). Case ids are minted by the
service (also on a touch, before the decision), so the model asserts each new id is fresh instead of predicting it.
The memory doubles run without a unit of work, so a refused fact's claim is not rolled back as Postgres rolls it
back: undeclared-type facts use never-reused ids and are never redelivered (the rollback itself is covered by the
integration tests). The HTTP `Idempotency-Key` middleware (byte-identical replay, `Idempotency-Replayed`, 409 on
reuse, replay classes) keeps its example tests in `internal/adapters/inbound/http/idempotency_*_test.go`.

### Hand mutations (each property must fail and shrink)

A hand-mutation script outside the tree (`go test -overlay`, so the sources are never edited) ran 21 mutants at
1000 checks; all were killed, 20 with a shrunk rapid counterexample:

- case: triage moving ASSIGNED back to TRIAGED, a touch audited in the caller's zone, a resolved case's payload
  refreshed, a resolved case escalating, a blank auto-resolve note recorded, the wrong error for a non-code resolution
  code, the triaged event losing its actor, the assigned event losing the assignee, Restore refusing
  lastSeen == openedAt, a manual open audited as the system, OpenOrTouch comparing only the source type;
- policy: a Redeclare skipping a version, a Redeclare rewriting the receiver, Declare keeping the caller's zone, the
  wrong error for a bad severity;
- service: a redelivered fact applied again, a manual retry refused as already open, a no-match correlation reported
  as applied, the auto-resolve window ignored, a rule with window 0 silently dropped. The replay-of-the-opening-id
  guard in OpenOrTouchException is unreachable through ConsumeFact (the claim answers first); that mutant is killed by
  the example test `TestOpenOrTouch_ReplayOfOpeningEventIsNoOp`.

## Not covered, and why

- Postgres adapters, the outbox relay, the SLA sweep (`sweep_sla.go`), the projector's analytical store and the consume loop (retry/backoff against a real reader) have example, BDD and integration tests only; the property tests run over the in-memory doubles, so a Postgres-only failure (see O-1) is invisible to them.
- REST handlers beyond the decoders, the NUL guard, the idempotency key and the paging query readers; the MCP tools are fuzzed at the handler level (the go-sdk schema validation in front of them is not).
- `make integration` (Docker) was not run locally: the daemon is unavailable on the machine that produced this PR; CI runs it.

## Findings

- decodeJSON-style `dec.More()` check: the A2A `decodeStrict` and the REST `decodeJSON` accepted a body with a stray closing bracket (`{}}`); fixed (kit), covered by the decoder fuzz targets.
- Wave 2: no new defect in the code. The upgraded case model, the policy model and the service model passed at 1000
  checks; the one accepted-but-unrestorable state they surfaced is O-6 (not reachable through the use cases).

## Observations (behaviour questions for the owner; nothing was changed)

- **O-1 `NewDedupKey` accepted a NUL in the site id: fixed in the decisions PR (branch `fix/exception-management-boundaries`).** The type and subject went through `ValidText` (non-blank, no NUL), the site only through `IsBlank`, so a Kafka payload with `"site_id": "\u0000"` passed the consumer and reached Postgres, which cannot store a NUL in text. `NewDedupKey` now refuses a NUL in the site with the existing `ErrInvalidSite`: the consumers' `fact()` already classifies it as poison (dead-lettered at once) and REST maps it to `invalid-exception`. `Restore` already ran the same constructor. Pinned by `TestNewDedupKeyRejectsBlankPartsAndKeepsAnEmptySite`, `TestDedupKeyProp` and `TestHandleMessage_NULInSiteIsPoison`. The queue is still only reachable through the REST policy declaration, which the NUL middleware guards.
- **O-2 `DedupKey.String()` is not injective for a part containing U+001F: no change (display-only).** `("t\x1fa","b","")` and `("t","a\x1fb","")` render the same string, but `String()` is used nowhere outside `TestDedupKeyProp`: the Postgres unique index is over the three columns, the repositories and `Equal` compare the three parts, and no log, event or API field carries the joined form. A display form that is never persisted or compared has no runtime effect, so it is not changed. The false comment ("a validated part cannot contain U+001F") is corrected: `String()` is documented as a display form that must not be used as an identity. `TestDedupKeyProp` keeps checking the split-back only for parts without U+001F.
- **O-3 The case aggregate does not enforce a non-decreasing clock: no change (not documented as a requirement).** `Touch(at)` or a transition with `at` earlier than `openedAt` succeeds, and the resulting snapshot fails `Restore` (and the table's `CHECK (last_seen_at >= opened_at)`). Neither the ADRs (0002: the domain reads no clock, the use cases and the sweeper pass `now`) nor the `ports.Clock` contract promise a monotone clock, and no use case documents refusing or clamping a stepped-back instant, so choosing between refusing the command (the fact would be dropped or retried) and clamping the instant is a product call: needs owner if a stepped-back server clock is a supported scenario. The model test keeps a non-decreasing clock and checks `Restore(Snapshot())` at every step.
- **O-4 No retryable consumer error was found.** With never-failing fakes every outcome of the thirteen fact consumers and the analytics consumer, for any data in a valid CloudEvents envelope, is nil or the dead-letter classification (and a redelivery gives the same class). The one transient path, an infrastructure error from the store, cannot be produced by the doubles.
- **O-5 The A2A `caseId` rule uses ASCII `\s`.** `validCaseID` mirrors the REST rule (`^case-[^\s/]+$`, RE2 `\s` is ASCII only), so a Unicode space (e.g. U+00A0) in the suffix is accepted, on both surfaces. The fuzz oracle follows the implemented rule.
- **O-6 `Declare`/`Redeclare` do not re-validate the rule they are handed; `Restore` does.** `Rule` has unexported
  fields, so outside the package only `NewRule` builds a valid one, but the zero value `exceptionpolicy.Rule{}` is
  still expressible: Declare accepts `AutoResolve: &Rule{}` and `Restore(Snapshot())` of the result fails with
  `ErrInvalidSourceType` (an accepted state that cannot be restored). The use case always goes through `NewRule`, so
  nothing reachable today produces it. Making Declare refuse it changes what the aggregate accepts, so it is left to
  the owner; `TestZeroRuleIsAcceptedButNotRestorableObservationO6` pins today's behaviour and the policy model only
  draws rules built by `NewRule`.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
