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
| `TestCaseStateMachineProp` | `internal/domain/exceptioncase` | TestCaseStateMachineProp drives one ExceptionCase through random commands (valid and invalid inputs, with and without a timestamp, on open and on resolved cases) and checks every step against the model: the status only moves forwa |
| `TestBreachesAtIsTheSLABoundaryProp` | `internal/domain/exceptioncase` | TestBreachesAtIsTheSLABoundaryProp: the SLA clock breaches exactly at openedAt + sla_minutes (inclusive) and never before, for any open time and budget. |
| `TestOpenValidationProp` | `internal/domain/exceptioncase` | TestOpenValidationProp: Open accepts exactly the inputs that satisfy every invariant: a single broken field is refused with that field's error, and a refused Open yields no case. |
| `TestOpenOrTouchProp` | `internal/domain/exceptioncase` | TestOpenOrTouchProp: a fact for an existing case's key touches it (same case, occurrence + 1, no new event); a fact for another key is refused and changes nothing; no case at all opens one. |
| `TestPolicyVersionsProp` | `internal/domain/exceptionpolicy` | TestPolicyVersionsProp: Declare starts at version 1; every Redeclare returns a NEW policy with version + 1 and the new fields, and leaves the receiver (the history) untouched; every version survives Snapshot/Restore unchanged. |
| `TestPolicyRuleIsDefensivelyCopiedProp` | `internal/domain/exceptionpolicy` | TestPolicyRuleIsDefensivelyCopiedProp: mutating the rule a caller passed in, or the one AutoResolve returns, never changes the policy. |
| `TestDeclareValidationProp` | `internal/domain/exceptionpolicy` | TestDeclareValidationProp: a single broken field is refused with that field's error, a refused Redeclare yields no policy, and a Redeclare for another source type is refused. |
| `TestSLADueProp` | `internal/domain/exceptionpolicy` | TestSLADueProp: SLADue is openedAt + sla_minutes, in UTC, for any open time. |
| `TestRuleMatchesProp` | `internal/domain/exceptionpolicy` | TestRuleMatchesProp: the auto-resolve matcher is exactly "same type AND the case's work-unit reference reverses to the correlated order id AND now <= lastOccurrence + within": the window boundary is inclusive and one nanosecond la |
| `TestNewRuleProp` | `internal/domain/exceptionpolicy` | TestNewRuleProp: a rule needs a full CloudEvents type and a window of at least one minute; whatever it accepts it reports back unchanged. |

## Not covered, and why

- Postgres adapters, the outbox relay, the SLA sweep (`sweep_sla.go`), the projector's analytical store and the consume loop (retry/backoff against a real reader) have example, BDD and integration tests only; the property tests run over the in-memory doubles, so a Postgres-only failure (see O-1) is invisible to them.
- REST handlers beyond the decoders, the NUL guard, the idempotency key and the paging query readers; the MCP tools are fuzzed at the handler level (the go-sdk schema validation in front of them is not).
- `make integration` (Docker) was not run locally: the daemon is unavailable on the machine that produced this PR; CI runs it.

## Findings

- decodeJSON-style `dec.More()` check: the A2A `decodeStrict` and the REST `decodeJSON` accepted a body with a stray closing bracket (`{}}`); fixed (kit), covered by the decoder fuzz targets.

## Observations (behaviour questions for the owner; nothing was changed)

- **O-1 `NewDedupKey` accepts a NUL in the site id.** The type and subject go through `ValidText` (non-blank, no NUL), the site only through `IsBlank`, and `Open`/`Triage` check the queue with `IsBlank` too. A Kafka payload with `"site_id": "\u0000"` (yard events) therefore passes the consumer and reaches Postgres, which cannot store a NUL in text; if that surfaces as a plain (non-poison) error the consumer retries the same message forever. Not verified against Postgres (no Docker here); the in-memory double accepts it, so the Kafka fuzz targets cannot see it. A fix (reject NUL in the site, so the fact is poison and dead-lettered) changes what the key accepts, so it is left to the owner. The queue is only reachable through the REST policy declaration, which the NUL middleware guards.
- **O-2 `DedupKey.String()` is not injective for a part containing U+001F.** The comment says a validated part cannot contain U+001F because it is an ECMA-262 space; it is not (`IsSpace` rightly follows ECMA-262, which has no U+001F), so `("t\x1fa","b","")` and `("t","a\x1fb","")` render the same string. Nothing uses `String()` for storage today (the Postgres unique index is over the three columns), so there is no runtime effect; `TestDedupKeyProp` checks the split-back only for parts without U+001F.
- **O-3 The case aggregate does not enforce a non-decreasing clock.** `Touch(at)` or a transition with `at` earlier than `openedAt` succeeds, and the resulting snapshot fails `Restore` (and the table's `CHECK (last_seen_at >= opened_at)`). The use cases pass the server clock, so this needs a clock that steps back; the model test uses a non-decreasing clock for that reason and checks `Restore(Snapshot())` at every step.
- **O-4 No retryable consumer error was found.** With never-failing fakes every outcome of the thirteen fact consumers and the analytics consumer, for any data in a valid CloudEvents envelope, is nil or the dead-letter classification (and a redelivery gives the same class). The one transient path, an infrastructure error from the store, cannot be produced by the doubles.
- **O-5 The A2A `caseId` rule uses ASCII `\s`.** `validCaseID` mirrors the REST rule (`^case-[^\s/]+$`, RE2 `\s` is ASCII only), so a Unicode space (e.g. U+00A0) in the suffix is accepted, on both surfaces. The fuzz oracle follows the implemented rule.
