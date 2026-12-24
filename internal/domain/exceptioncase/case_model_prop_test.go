package exceptioncase_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// The case model test (STANDARD section 2). The model below is written from the documented rules (ADR 0002 and the
// method comments), not from the aggregate's code: a status enum, counters, the audit entries and the full domain
// events each accepted command must add, and the error each refused command must return, predicted in the order the
// rules are documented. Every step compares every getter, the snapshot and the pending events with the model, so a
// refused command that changes anything fails at once.

const (
	pbtCaseID  = "case-1"
	pbtEventID = "ev-1"
	pbtType    = "com.warehouse.wes.x.y.Z"
)

// brt is a non-UTC zone: commands sometimes arrive stamped in it, and the aggregate must record UTC.
var brt = time.FixedZone("BRT", -3*60*60)

func pbtKey(t *rapid.T, subject string) shared.DedupKey {
	k, err := shared.NewDedupKey(pbtType, subject, "")
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	return k
}

// modelAuto is the auto-resolution evidence the model expects.
type modelAuto struct{ rule, typ, id string }

// caseModel is the oracle for one Case.
type caseModel struct {
	key        shared.DedupKey
	status     exceptioncase.Status
	severity   shared.Severity
	queue      string
	assignee   string
	escalated  bool
	occ        int64
	version    int64
	openedAt   time.Time
	lastSeen   time.Time
	sla        int64
	payload    []byte
	code       string
	rootCause  string
	note       string
	resolvedAt time.Time
	auto       *modelAuto
	audit      []exceptioncase.AuditEntry
	events     []exceptioncase.Event
}

func (m *caseModel) closed() bool { return m.status == exceptioncase.StatusResolved }
func (m *caseModel) due() time.Time {
	return m.openedAt.Add(time.Duration(m.sla) * time.Minute)
}

func (m *caseModel) header(at time.Time) exceptioncase.Header {
	return exceptioncase.Header{Case: pbtCaseID, Version: m.version, At: at.UTC()}
}

// accept records one accepted transition: version + 1, one audit entry and, when ev is non-nil, the event built
// for the new version.
func (m *caseModel) accept(action string, actor shared.Actor, at time.Time, ev func() exceptioncase.Event) {
	m.version++
	m.audit = append(m.audit, exceptioncase.AuditEntry{Action: action, Actor: actor, At: at.UTC()})
	if ev != nil {
		m.events = append(m.events, ev())
	}
}

// Generator tables. Each entry carries the validity facts the documented rules look at, so the model predicts the
// refusal without calling the shared helpers the aggregate calls.
type pbtSev struct {
	v  shared.Severity
	ok bool
}

type pbtText struct {
	v     string
	blank bool // empty or only white space (ECMA-262 spaces included)
	nul   bool
}

func (x pbtText) valid() bool { return !x.blank && !x.nul }

type pbtCode struct {
	v    string
	text bool // non-blank, no NUL
	code bool // ^[A-Z0-9_]+$
}

type pbtActor struct {
	v  shared.Actor
	ok bool
}

var (
	pbtSeverities = []pbtSev{
		{shared.SeverityLow, true}, {shared.SeverityMedium, true}, {shared.SeverityHigh, true}, {shared.SeverityCritical, true},
		{"", false}, {"low", false}, {"URGENT", false},
	}
	pbtTexts = []pbtText{
		{"ps-main", false, false}, {"ps-2", false, false}, {"amy", false, false}, {"x", false, false},
		{"", true, false}, {"  ", true, false}, {"\u00a0\ufeff\t", true, false}, {"ps\x00", false, true},
	}
	pbtCodes = []pbtCode{
		{"FIXED", true, true}, {"ROOT_1", true, true}, {"9", true, true},
		{"fixed", true, false}, {"A B", true, false}, {"A\n", true, false}, {"", false, false}, {" ", false, false}, {"A\x00", false, false},
	}
	pbtActors = []pbtActor{
		{shared.Actor{Kind: shared.ActorOperator, Name: "amy"}, true},
		{shared.Actor{Kind: shared.ActorOperator, Name: "bo"}, true},
		{shared.System(), true},
		{shared.Actor{Kind: shared.ActorPolicy, Name: "rule-1"}, true},
		{shared.Actor{Kind: "bogus", Name: "x"}, false},
		{shared.Actor{Kind: shared.ActorOperator, Name: " "}, false},
		{shared.Actor{Kind: shared.ActorSystem, Name: "other"}, false},
	}
	// pbtNotes are the variadic AutoResolve notes: the args passed and the note the rule says is recorded.
	pbtNotes = []struct {
		args []string
		want string
	}{
		{nil, ""}, {[]string{""}, ""}, {[]string{"  "}, ""}, {[]string{"\u2028"}, ""},
		{[]string{"REWORK"}, "REWORK"}, {[]string{"REWORK", "IGNORED"}, "REWORK"},
	}
)

// caseHarness drives a Case next to its model; one method per action, so the state machine stays flat.
type caseHarness struct {
	c           *exceptioncase.Case
	m           caseModel
	now         time.Time
	lastVersion int64
	cov         *modelCoverage
}

// newCaseHarness opens a case through Open (a consumed fact, system actor) or OpenManual (an operator) and builds
// the model's start state from the input alone.
func newCaseHarness(t *rapid.T, cov *modelCoverage) *caseHarness {
	openedAt := time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC).Add(time.Duration(rapid.IntRange(0, 100000).Draw(t, "openOffsetMin")) * time.Minute)
	sev := rapid.SampledFrom([]shared.Severity{shared.SeverityLow, shared.SeverityMedium, shared.SeverityHigh, shared.SeverityCritical}).Draw(t, "sev")
	sla := rapid.Int64Range(1, 120).Draw(t, "sla")
	payload := rapid.SliceOfN(rapid.Byte(), 1, 8).Draw(t, "payload")
	key := pbtKey(t, "subj-1")
	stamp := openedAt
	if rapid.Bool().Draw(t, "openInBRT") {
		stamp = openedAt.In(brt)
	}
	in := exceptioncase.OpenInput{
		CaseID: pbtCaseID, Key: key, Severity: sev, Queue: "ps-main", SLAMinutes: sla,
		SourceEventID: pbtEventID, Payload: payload, At: stamp,
	}
	opener := shared.System()
	var c *exceptioncase.Case
	var err error
	if rapid.Bool().Draw(t, "manual") {
		opener = shared.Actor{Kind: shared.ActorOperator, Name: "amy"}
		c, err = exceptioncase.OpenManual(in, opener)
	} else {
		c, err = exceptioncase.Open(in)
	}
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	h := &caseHarness{c: c, now: openedAt, cov: cov, m: caseModel{
		key: key, status: exceptioncase.StatusOpen, severity: sev, queue: "ps-main", occ: 1,
		openedAt: openedAt, lastSeen: openedAt, sla: sla, payload: bytes.Clone(payload),
	}}
	h.m.accept(exceptioncase.ActionOpened, opener, openedAt, func() exceptioncase.Event {
		return exceptioncase.ExceptionOpened{
			Header: h.m.header(openedAt), Key: key, Severity: sev, Queue: "ps-main",
			SLADueAt: h.m.due(), SourceEventID: pbtEventID, SourcePayload: bytes.Clone(payload), Actor: opener,
		}
	})
	return h
}

// at draws the instant of the next command: the clock moves forward (never back, like the service clock: see
// PBT.md O-3), one time in ten the command arrives without a timestamp, and some instants are stamped in BRT.
func (h *caseHarness) at(t *rapid.T) time.Time {
	if rapid.IntRange(0, 9).Draw(t, "noTime") == 0 {
		return time.Time{}
	}
	h.now = h.now.Add(time.Duration(rapid.Int64Range(0, 90).Draw(t, "advanceMin")) * time.Minute)
	if rapid.IntRange(0, 3).Draw(t, "inBRT") == 0 {
		return h.now.In(brt)
	}
	return h.now
}

// atNearDue draws, half the time, exactly the SLA due instant or one nanosecond before it (when the clock has not
// passed it yet), so the inclusive breach boundary is exercised; otherwise a plain at().
func (h *caseHarness) atNearDue(t *rapid.T) time.Time {
	due := h.m.due()
	if !h.now.After(due.Add(-time.Nanosecond)) && rapid.Bool().Draw(t, "nearDue") {
		h.now = due.Add(-time.Duration(rapid.IntRange(0, 1).Draw(t, "dueOffsetNs")))
		return h.now
	}
	return h.at(t)
}

// expect checks the command's error against the model's prediction (want nil = accepted), applies the model update
// on acceptance, and compares the whole aggregate with the model.
func (h *caseHarness) expect(t *rapid.T, name string, err, want error, apply func()) {
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("%s: got %v, model refuses with %v (status %s)", name, err, want, h.m.status)
	case want == nil && err != nil:
		t.Fatalf("%s: %v, the model accepts it (status %s)", name, err, h.m.status)
	case want == nil:
		apply()
		h.cov.mark("ok:" + name)
	default:
		h.cov.mark("refused:" + name)
	}
	h.compare(t, name)
}

func predictTime(at time.Time) error {
	if at.IsZero() {
		return exceptioncase.ErrNoTimestamp
	}
	return nil
}

func (h *caseHarness) touched(at time.Time, payload []byte) {
	h.m.occ++
	h.m.lastSeen = at.UTC()
	if payload != nil && !h.m.closed() {
		h.m.payload = bytes.Clone(payload)
	}
	if h.m.closed() {
		h.cov.mark("touchedResolved")
	}
	h.m.accept(exceptioncase.ActionTouched, shared.System(), at, nil)
}

func (h *caseHarness) touch(t *rapid.T) {
	at := h.at(t)
	h.expect(t, "touch", h.c.Touch(at), predictTime(at), func() { h.touched(at, nil) })
}

func (h *caseHarness) touchWithPayload(t *rapid.T) {
	at := h.at(t)
	payload := rapid.SliceOfN(rapid.Byte(), 0, 6).Draw(t, "newPayload")
	want := predictTime(at)
	if len(payload) == 0 {
		want = exceptioncase.ErrEmptySourcePayload
	}
	h.expect(t, "touchPayload", h.c.TouchWithPayload(at, payload), want, func() { h.touched(at, payload) })
}

// openOrTouch runs the dedup decision against the live case: the same key touches it, another key is refused.
func (h *caseHarness) openOrTouch(t *rapid.T) {
	key := h.m.key
	if rapid.IntRange(0, 2).Draw(t, "otherKey") == 0 {
		key = pbtKey(t, "subj-2")
	}
	at := h.at(t)
	got, err := exceptioncase.OpenOrTouch(h.c, exceptioncase.OpenInput{
		CaseID: "case-2", Key: key, Severity: shared.SeverityLow, Queue: "q", SLAMinutes: 5,
		SourceEventID: "ev-2", Payload: []byte(`{}`), At: at,
	})
	want := predictTime(at)
	if key != h.m.key {
		want = exceptioncase.ErrKeyMismatch
	}
	if (err == nil) != (got == h.c) || (err != nil && got != nil) {
		t.Fatalf("OpenOrTouch returned %p, %v; the live case is %p", got, err, h.c)
	}
	h.expect(t, "openOrTouch", err, want, func() { h.touched(at, nil) })
}

func predictTriage(closed bool, sev pbtSev, q pbtText, a pbtActor, at time.Time) error {
	switch {
	case closed:
		return exceptioncase.ErrCaseClosed
	case !sev.ok:
		return exceptioncase.ErrInvalidSeverity
	case q.blank:
		return exceptioncase.ErrBlankQueue
	case !a.ok:
		return exceptioncase.ErrInvalidActor
	}
	return predictTime(at)
}

func (h *caseHarness) triage(t *rapid.T) {
	sev := rapid.SampledFrom(pbtSeverities).Draw(t, "sev")
	q := rapid.SampledFrom(pbtTexts).Draw(t, "queue")
	a := rapid.SampledFrom(pbtActors).Draw(t, "actor")
	at := h.at(t)
	want := predictTriage(h.m.closed(), sev, q, a, at)
	h.expect(t, "triage", h.c.Triage(sev.v, q.v, a.v, at), want, func() {
		h.m.severity, h.m.queue = sev.v, q.v
		if h.m.status == exceptioncase.StatusOpen {
			h.m.status = exceptioncase.StatusTriaged
		}
		h.m.accept(exceptioncase.ActionTriaged, a.v, at, func() exceptioncase.Event {
			return exceptioncase.ExceptionTriaged{Header: h.m.header(at), Severity: sev.v, Queue: q.v, Actor: a.v}
		})
	})
}

func predictAssign(closed bool, who pbtText, a pbtActor, at time.Time) error {
	switch {
	case closed:
		return exceptioncase.ErrCaseClosed
	case !who.valid():
		return exceptioncase.ErrBlankAssignee
	case !a.ok:
		return exceptioncase.ErrInvalidActor
	}
	return predictTime(at)
}

func (h *caseHarness) assign(t *rapid.T) {
	who := rapid.SampledFrom(pbtTexts).Draw(t, "assignee")
	a := rapid.SampledFrom(pbtActors).Draw(t, "actor")
	at := h.at(t)
	h.expect(t, "assign", h.c.Assign(who.v, a.v, at), predictAssign(h.m.closed(), who, a, at), func() {
		h.m.assignee, h.m.status = who.v, exceptioncase.StatusAssigned
		h.m.accept(exceptioncase.ActionAssigned, a.v, at, func() exceptioncase.Event {
			return exceptioncase.ExceptionAssigned{Header: h.m.header(at), Assignee: who.v, Actor: a.v}
		})
	})
}

func predictResolve(closed bool, code, root pbtCode, a pbtActor, at time.Time) error {
	switch {
	case closed:
		return exceptioncase.ErrCaseClosed
	case !code.text:
		return exceptioncase.ErrBlankResolutionCode
	case !root.text:
		return exceptioncase.ErrBlankRootCause
	case !code.code:
		return exceptioncase.ErrInvalidResolutionCode
	case !root.code:
		return exceptioncase.ErrInvalidRootCause
	case !a.ok:
		return exceptioncase.ErrInvalidActor
	}
	return predictTime(at)
}

func (h *caseHarness) resolve(t *rapid.T) {
	code := rapid.SampledFrom(pbtCodes).Draw(t, "code")
	root := rapid.SampledFrom(pbtCodes).Draw(t, "root")
	a := rapid.SampledFrom(pbtActors).Draw(t, "actor")
	note := rapid.SampledFrom([]string{"", "done", "free text, not a code"}).Draw(t, "note")
	at := h.at(t)
	want := predictResolve(h.m.closed(), code, root, a, at)
	h.expect(t, "resolve", h.c.Resolve(code.v, root.v, note, a.v, at), want, func() {
		h.m.status, h.m.code, h.m.rootCause, h.m.note, h.m.resolvedAt = exceptioncase.StatusResolved, code.v, root.v, note, at.UTC()
		h.m.accept(exceptioncase.ActionResolved, a.v, at, func() exceptioncase.Event {
			return exceptioncase.ExceptionResolved{Header: h.m.header(at), ResolutionCode: code.v, RootCause: root.v, Note: note, Actor: a.v}
		})
	})
}

func predictAutoResolve(closed bool, rule, typ, id pbtText, at time.Time) error {
	switch {
	case closed:
		return exceptioncase.ErrCaseClosed
	case !rule.valid():
		return exceptioncase.ErrBlankRuleID
	case !typ.valid() || !id.valid():
		return exceptioncase.ErrBlankCorrelation
	}
	return predictTime(at)
}

func (h *caseHarness) autoResolve(t *rapid.T) {
	rule := rapid.SampledFrom(pbtTexts).Draw(t, "rule")
	typ := rapid.SampledFrom(pbtTexts).Draw(t, "type")
	id := rapid.SampledFrom(pbtTexts).Draw(t, "eventId")
	note := rapid.SampledFrom(pbtNotes).Draw(t, "note")
	at := h.at(t)
	want := predictAutoResolve(h.m.closed(), rule, typ, id, at)
	h.expect(t, "autoResolve", h.c.AutoResolve(rule.v, typ.v, id.v, at, note.args...), want, func() {
		h.m.status, h.m.code, h.m.rootCause, h.m.note, h.m.resolvedAt = exceptioncase.StatusResolved, "AUTO_RESOLVED", typ.v, note.want, at.UTC()
		h.m.auto = &modelAuto{rule: rule.v, typ: typ.v, id: id.v}
		policy := shared.Actor{Kind: shared.ActorPolicy, Name: rule.v}
		h.m.accept(exceptioncase.ActionAutoResolved, policy, at, func() exceptioncase.Event {
			return exceptioncase.ExceptionAutoResolved{Header: h.m.header(at), RuleID: rule.v, CorrelatedType: typ.v, CorrelatedEventID: id.v, Note: note.want}
		})
	})
}

// escalation runs Escalate (bySLA) or EscalateOnSourceFact: raised at most once, a no-op (false, nil) on a resolved
// or already escalated case, refused before the deadline for the SLA flavour, and it never changes the status.
func (h *caseHarness) escalation(t *rapid.T, bySLA bool) {
	name := "escalateOnFact"
	at := h.at(t)
	if bySLA {
		name = "escalate"
		at = h.atNearDue(t)
	}
	var did bool
	var err error
	if bySLA {
		did, err = h.c.Escalate(at)
	} else {
		did, err = h.c.EscalateOnSourceFact(at)
	}
	want, flag := predictTime(at), false
	switch {
	case want != nil:
	case h.m.closed() || h.m.escalated:
		h.cov.mark("noop:" + name)
	case bySLA && at.Before(h.m.due()):
		want = exceptioncase.ErrNotBreached
	default:
		flag = true
	}
	if did != flag {
		t.Fatalf("%s(%v) reported escalated=%v, model %v", name, at, did, flag)
	}
	h.expect(t, name, err, want, func() {
		if !flag {
			return
		}
		h.m.escalated = true
		h.cov.mark("escalated:" + name)
		h.m.accept(exceptioncase.ActionEscalated, shared.System(), at, func() exceptioncase.Event {
			return exceptioncase.ExceptionEscalated{Header: h.m.header(at), SLADueAt: h.m.due()}
		})
	})
}

func (h *caseHarness) escalate(t *rapid.T)         { h.escalation(t, true) }
func (h *caseHarness) escalateOnSource(t *rapid.T) { h.escalation(t, false) }

func (h *caseHarness) state() string {
	if h.m.auto != nil {
		return "AUTO_RESOLVED"
	}
	return string(h.m.status)
}

func runCaseModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t, cov)
		h.check(t)
		cov.repeat(t, map[string]func(*rapid.T){
			"touch":          h.touch,
			"touchPayload":   h.touchWithPayload,
			"openOrTouch":    h.openOrTouch,
			"triage":         h.triage,
			"assign":         h.assign,
			"resolve":        h.resolve,
			"autoResolve":    h.autoResolve,
			"escalate":       h.escalate,
			"escalateOnFact": h.escalateOnSource,
		}, h.check, h.state)
	})
}

// TestCaseStateMachineProp drives one ExceptionCase through random commands (valid and invalid inputs, with and
// without a timestamp, in UTC and in another zone, on open and on resolved cases) and checks every step against the
// model: each refusal is the documented error and changes nothing, each acceptance adds exactly the audit entry and
// the full domain event the model predicts, the status only moves forward (RESOLVED is terminal: only touches still
// count), ESCALATED is raised at most once, and every reachable state survives a Snapshot/Restore round trip.
func TestCaseStateMachineProp(t *testing.T) { runCaseModel(t, nil) }

// TestCaseStateMachinePropCoverage: at rapid's default 100 checks (the way gremlins runs it) the generators reach
// every status, both resolutions, both escalation paths, a touch after resolution, and every command both accepted
// and refused.
func TestCaseStateMachinePropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runCaseModel(t, cov)
	want := []string{
		string(exceptioncase.StatusOpen), string(exceptioncase.StatusTriaged), string(exceptioncase.StatusAssigned),
		string(exceptioncase.StatusResolved), "AUTO_RESOLVED", "touchedResolved",
		"escalated:escalate", "escalated:escalateOnFact", "noop:escalate", "noop:escalateOnFact",
	}
	for _, a := range []string{"touch", "touchPayload", "openOrTouch", "triage", "assign", "resolve", "autoResolve", "escalate", "escalateOnFact"} {
		want = append(want, "ok:"+a, "refused:"+a)
	}
	cov.require(t, want...)
}
