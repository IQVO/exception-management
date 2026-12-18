package exceptioncase_test

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// modelEvent is one domain event the model expects the aggregate to have raised.
type modelEvent struct {
	name    string
	version int64
}

// caseModel is the oracle for a Case: what the status machine, the occurrence counter, the audit trail and the
// event list must be after every accepted (or refused) command, written from the documented rules, not from the code.
type caseModel struct {
	status    exceptioncase.Status
	severity  shared.Severity
	queue     string
	assignee  string
	escalated bool
	occ       int64
	version   int64
	openedAt  time.Time
	lastSeen  time.Time
	sla       int64
	payload   []byte
	actions   []string
	events    []modelEvent
	code      string
	rootCause string
	note      string
	resolveAt time.Time
}

func (m *caseModel) closed() bool { return m.status == exceptioncase.StatusResolved }
func (m *caseModel) due() time.Time {
	return m.openedAt.Add(time.Duration(m.sla) * time.Minute)
}

// accept records one accepted transition: version + 1, one audit entry, and (for the ones that raise) one event.
func (m *caseModel) accept(action, event string) {
	m.version++
	m.actions = append(m.actions, action)
	if event != "" {
		m.events = append(m.events, modelEvent{event, m.version})
	}
}

type pbtOption[T any] struct {
	v  T
	ok bool
}

var (
	pbtSeverities = []pbtOption[shared.Severity]{
		{shared.SeverityLow, true}, {shared.SeverityMedium, true}, {shared.SeverityHigh, true}, {shared.SeverityCritical, true},
		{"", false}, {"low", false}, {"URGENT", false},
	}
	pbtTexts = []pbtOption[string]{
		{"ps-main", true}, {"ps-2", true}, {"amy", true}, {"", false}, {"  ", false}, {"\u00a0\ufeff\t", false},
	}
	pbtCodes = []pbtOption[string]{
		{"FIXED", true}, {"ROOT_1", true}, {"fixed", false}, {"A B", false}, {"", false}, {"A\n", false},
	}
	pbtActors = []pbtOption[shared.Actor]{
		{shared.Actor{Kind: shared.ActorOperator, Name: "amy"}, true},
		{shared.System(), true},
		{shared.Actor{Kind: shared.ActorPolicy, Name: "rule-1"}, true},
		{shared.Actor{Kind: "bogus", Name: "x"}, false},
		{shared.Actor{Kind: shared.ActorOperator, Name: " "}, false},
		{shared.Actor{Kind: shared.ActorSystem, Name: "other"}, false},
	}
)

func pbtDraw[T any](t *rapid.T, label string, opts []pbtOption[T]) pbtOption[T] {
	return rapid.SampledFrom(opts).Draw(t, label)
}

// caseHarness drives a Case next to its model; one method per action, so the state machine stays flat.
type caseHarness struct {
	c      *exceptioncase.Case
	m      caseModel
	now    time.Time
	before exceptioncase.Snapshot
	evN    int
}

func newCaseHarness(t *rapid.T) *caseHarness {
	openedAt := time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC).Add(time.Duration(rapid.IntRange(0, 100000).Draw(t, "openOffsetMin")) * time.Minute)
	sev := rapid.SampledFrom([]shared.Severity{shared.SeverityLow, shared.SeverityMedium, shared.SeverityHigh, shared.SeverityCritical}).Draw(t, "sev")
	sla := rapid.Int64Range(1, 120).Draw(t, "sla")
	payload := rapid.SliceOfN(rapid.Byte(), 1, 8).Draw(t, "payload")
	key, err := shared.NewDedupKey("com.warehouse.wes.x.y.Z", "subj-1", "")
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	c, err := exceptioncase.Open(exceptioncase.OpenInput{
		CaseID: "case-1", Key: key, Severity: sev, Queue: "ps-main", SLAMinutes: sla,
		SourceEventID: "ev-1", Payload: payload, At: openedAt,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return &caseHarness{c: c, now: openedAt, m: caseModel{
		status: exceptioncase.StatusOpen, severity: sev, queue: "ps-main", occ: 1, version: 1,
		openedAt: openedAt, lastSeen: openedAt, sla: sla, payload: payload,
		actions: []string{exceptioncase.ActionOpened}, events: []modelEvent{{"ExceptionOpened", 1}},
	}}
}

// at draws the instant of the next command: the clock moves forward (never back, like the service clock), and one
// time in ten the command arrives without a timestamp.
func (h *caseHarness) at(t *rapid.T) time.Time {
	if rapid.IntRange(0, 9).Draw(t, "noTime") == 0 {
		return time.Time{}
	}
	h.now = h.now.Add(time.Duration(rapid.Int64Range(0, 90).Draw(t, "advanceMin")) * time.Minute)
	return h.now
}

func (h *caseHarness) begin() {
	h.before = h.c.Snapshot()
	h.evN = len(h.c.DomainEvents())
}

// refused: the command failed with want (when non-nil), and changed nothing: no field, no audit entry, no event.
func (h *caseHarness) refused(t *rapid.T, op string, err, want error) {
	if err == nil {
		t.Fatalf("%s: accepted, the model refuses it (status %s)", op, h.m.status)
	}
	if want != nil && !errors.Is(err, want) {
		t.Fatalf("%s: %v, want %v", op, err, want)
	}
	h.unchanged(t, op)
}

func (h *caseHarness) unchanged(t *rapid.T, op string) {
	if !reflect.DeepEqual(h.c.Snapshot(), h.before) || len(h.c.DomainEvents()) != h.evN {
		t.Fatalf("%s: the case changed", op)
	}
}

func (h *caseHarness) accepted(t *rapid.T, op string, err error) {
	if err != nil {
		t.Fatalf("%s: %v, the model accepts it (status %s)", op, err, h.m.status)
	}
}

func (h *caseHarness) touch(t *rapid.T) {
	h.begin()
	at := h.at(t)
	err := h.c.Touch(at)
	if at.IsZero() {
		h.refused(t, "Touch", err, exceptioncase.ErrNoTimestamp)
		return
	}
	h.accepted(t, "Touch", err)
	h.m.occ++
	h.m.lastSeen = at
	h.m.accept(exceptioncase.ActionTouched, "")
}

func (h *caseHarness) touchWithPayload(t *rapid.T) {
	h.begin()
	at := h.at(t)
	payload := rapid.SliceOfN(rapid.Byte(), 0, 6).Draw(t, "newPayload")
	err := h.c.TouchWithPayload(at, payload)
	switch {
	case len(payload) == 0:
		h.refused(t, "TouchWithPayload", err, exceptioncase.ErrEmptySourcePayload)
	case at.IsZero():
		h.refused(t, "TouchWithPayload", err, exceptioncase.ErrNoTimestamp)
	default:
		h.accepted(t, "TouchWithPayload", err)
		h.m.occ++
		h.m.lastSeen = at
		if !h.m.closed() {
			h.m.payload = payload
		}
		h.m.accept(exceptioncase.ActionTouched, "")
	}
}

func (h *caseHarness) triage(t *rapid.T) {
	h.begin()
	sev, q, actor := pbtDraw(t, "sev", pbtSeverities), pbtDraw(t, "queue", pbtTexts), pbtDraw(t, "actor", pbtActors)
	at := h.at(t)
	err := h.c.Triage(sev.v, q.v, actor.v, at)
	if h.m.closed() {
		h.refused(t, "Triage", err, exceptioncase.ErrCaseClosed)
		return
	}
	if !sev.ok || !q.ok || !actor.ok || at.IsZero() {
		h.refused(t, "Triage", err, nil)
		return
	}
	h.accepted(t, "Triage", err)
	h.m.severity, h.m.queue = sev.v, q.v
	if h.m.status == exceptioncase.StatusOpen {
		h.m.status = exceptioncase.StatusTriaged
	}
	h.m.accept(exceptioncase.ActionTriaged, "ExceptionTriaged")
}

func (h *caseHarness) assign(t *rapid.T) {
	h.begin()
	who, actor := pbtDraw(t, "assignee", pbtTexts), pbtDraw(t, "actor", pbtActors)
	at := h.at(t)
	err := h.c.Assign(who.v, actor.v, at)
	if h.m.closed() {
		h.refused(t, "Assign", err, exceptioncase.ErrCaseClosed)
		return
	}
	if !who.ok || !actor.ok || at.IsZero() {
		h.refused(t, "Assign", err, nil)
		return
	}
	h.accepted(t, "Assign", err)
	h.m.assignee, h.m.status = who.v, exceptioncase.StatusAssigned
	h.m.accept(exceptioncase.ActionAssigned, "ExceptionAssigned")
}

func (h *caseHarness) resolve(t *rapid.T) {
	h.begin()
	code, root, actor := pbtDraw(t, "code", pbtCodes), pbtDraw(t, "root", pbtCodes), pbtDraw(t, "actor", pbtActors)
	note := rapid.SampledFrom([]string{"", "done", "free text, not a code"}).Draw(t, "note")
	at := h.at(t)
	err := h.c.Resolve(code.v, root.v, note, actor.v, at)
	if h.m.closed() {
		h.refused(t, "Resolve", err, exceptioncase.ErrCaseClosed)
		return
	}
	if !code.ok || !root.ok || !actor.ok || at.IsZero() {
		h.refused(t, "Resolve", err, nil)
		return
	}
	h.accepted(t, "Resolve", err)
	h.m.status, h.m.code, h.m.rootCause, h.m.note, h.m.resolveAt = exceptioncase.StatusResolved, code.v, root.v, note, at
	h.m.accept(exceptioncase.ActionResolved, "ExceptionResolved")
}

func (h *caseHarness) autoResolve(t *rapid.T) {
	h.begin()
	rule, typ, id := pbtDraw(t, "rule", pbtTexts), pbtDraw(t, "type", pbtTexts), pbtDraw(t, "eventId", pbtTexts)
	note := rapid.SampledFrom([]string{"", "  ", "REWORK"}).Draw(t, "note")
	at := h.at(t)
	err := h.c.AutoResolve(rule.v, typ.v, id.v, at, note)
	if h.m.closed() {
		h.refused(t, "AutoResolve", err, exceptioncase.ErrCaseClosed)
		return
	}
	if !rule.ok || !typ.ok || !id.ok || at.IsZero() {
		h.refused(t, "AutoResolve", err, nil)
		return
	}
	h.accepted(t, "AutoResolve", err)
	h.m.status, h.m.code, h.m.rootCause, h.m.resolveAt = exceptioncase.StatusResolved, "AUTO_RESOLVED", typ.v, at
	h.m.note = ""
	if !shared.IsBlank(note) {
		h.m.note = note
	}
	h.m.accept(exceptioncase.ActionAutoResolved, "ExceptionAutoResolved")
}

// escalation runs Escalate (bySLA) or EscalateOnSourceFact: raised at most once, never on a resolved case, never
// before the deadline for the SLA flavour, and it never changes the status.
func (h *caseHarness) escalation(t *rapid.T, bySLA bool) {
	h.begin()
	at := h.at(t)
	var did bool
	var err error
	op := "EscalateOnSourceFact"
	if bySLA {
		op = "Escalate"
		did, err = h.c.Escalate(at)
	} else {
		did, err = h.c.EscalateOnSourceFact(at)
	}
	switch {
	case at.IsZero():
		h.refused(t, op, err, exceptioncase.ErrNoTimestamp)
	case h.m.closed() || h.m.escalated:
		h.accepted(t, op, err)
		if did {
			t.Fatalf("%s: reported a new escalation on a resolved/escalated case", op)
		}
		h.unchanged(t, op)
	case bySLA && at.Before(h.m.due()):
		h.refused(t, op, err, exceptioncase.ErrNotBreached)
	default:
		h.accepted(t, op, err)
		if !did {
			t.Fatalf("%s: no escalation although the case is open, unescalated and breached", op)
		}
		h.m.escalated = true
		h.m.accept(exceptioncase.ActionEscalated, "ExceptionEscalated")
	}
}

func (h *caseHarness) escalate(t *rapid.T)         { h.escalation(t, true) }
func (h *caseHarness) escalateOnSource(t *rapid.T) { h.escalation(t, false) }

// check compares every observable of the aggregate with the model and round-trips the snapshot.
func (h *caseHarness) check(t *rapid.T) {
	c, m := h.c, &h.m
	if c.Status() != m.status || c.Severity() != m.severity || c.Queue() != m.queue || c.Assignee() != m.assignee ||
		c.Escalated() != m.escalated || c.Occurrence() != m.occ || c.Version() != m.version {
		t.Fatalf("state: %s/%s/%q/%q/esc=%v/occ=%d/v=%d, model %s/%s/%q/%q/esc=%v/occ=%d/v=%d",
			c.Status(), c.Severity(), c.Queue(), c.Assignee(), c.Escalated(), c.Occurrence(), c.Version(),
			m.status, m.severity, m.queue, m.assignee, m.escalated, m.occ, m.version)
	}
	h.checkClockAndResolution(t)
	h.checkTrail(t)
	h.checkRoundTrip(t)
}

func (h *caseHarness) checkClockAndResolution(t *rapid.T) {
	c, m := h.c, &h.m
	if !c.OpenedAt().Equal(m.openedAt) || !c.LastSeenAt().Equal(m.lastSeen) || !c.SLADueAt().Equal(m.due()) || c.SLAMinutes() != m.sla {
		t.Fatalf("clock: opened %v seen %v due %v, model %v %v %v", c.OpenedAt(), c.LastSeenAt(), c.SLADueAt(), m.openedAt, m.lastSeen, m.due())
	}
	if !bytes.Equal(c.SourcePayload(), m.payload) {
		t.Fatalf("payload %q, model %q", c.SourcePayload(), m.payload)
	}
	if c.ResolutionCode() != m.code || c.RootCause() != m.rootCause || c.Note() != m.note || !c.ResolvedAt().Equal(m.resolveAt) {
		t.Fatalf("resolution %q/%q/%q/%v, model %q/%q/%q/%v", c.ResolutionCode(), c.RootCause(), c.Note(), c.ResolvedAt(), m.code, m.rootCause, m.note, m.resolveAt)
	}
}

// checkTrail: one audit entry per accepted transition (so len == version), in the model's order and non-decreasing
// in time; the events match the model by name and version.
func (h *caseHarness) checkTrail(t *rapid.T) {
	trail := h.c.AuditTrail()
	actions := make([]string, len(trail))
	for i, e := range trail {
		actions[i] = e.Action
		if i > 0 && e.At.Before(trail[i-1].At) {
			t.Fatalf("audit time went backwards at %d: %v < %v", i, e.At, trail[i-1].At)
		}
	}
	if !slices.Equal(actions, h.m.actions) || int64(len(trail)) != h.c.Version() {
		t.Fatalf("audit %v (version %d), model %v", actions, h.c.Version(), h.m.actions)
	}
	events := h.c.DomainEvents()
	if len(events) != len(h.m.events) {
		t.Fatalf("%d events, model %d", len(events), len(h.m.events))
	}
	for i, e := range events {
		if e.EventName() != h.m.events[i].name || e.CaseVersion() != h.m.events[i].version || e.CaseID() != h.c.ID() {
			t.Fatalf("event %d = %s v%d (%s), model %+v", i, e.EventName(), e.CaseVersion(), e.CaseID(), h.m.events[i])
		}
	}
}

func (h *caseHarness) checkRoundTrip(t *rapid.T) {
	snap := h.c.Snapshot()
	back, err := exceptioncase.Restore(snap)
	if err != nil {
		t.Fatalf("Restore(Snapshot()) of a reachable state: %v", err)
	}
	if !reflect.DeepEqual(back.Snapshot(), snap) || len(back.DomainEvents()) != 0 {
		t.Fatalf("snapshot round trip changed the case:\n got %+v\nwant %+v", back.Snapshot(), snap)
	}
}

// TestCaseStateMachineProp drives one ExceptionCase through random commands (valid and invalid inputs, with and
// without a timestamp, on open and on resolved cases) and checks every step against the model: the status only moves
// forward (RESOLVED is terminal: only Touch still counts), a refused command changes nothing, there is exactly one
// audit entry per accepted transition, ESCALATED is raised at most once, and every reachable state survives a
// Snapshot/Restore round trip.
func TestCaseStateMachineProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t)
		h.check(t)
		t.Repeat(map[string]func(*rapid.T){
			"touch":          h.touch,
			"touchPayload":   h.touchWithPayload,
			"triage":         h.triage,
			"assign":         h.assign,
			"resolve":        h.resolve,
			"autoResolve":    h.autoResolve,
			"escalate":       h.escalate,
			"escalateOnFact": h.escalateOnSource,
			"":               h.check,
		})
	})
}

// TestBreachesAtIsTheSLABoundaryProp: the SLA clock breaches exactly at openedAt + sla_minutes (inclusive) and never
// before, for any open time and budget.
func TestBreachesAtIsTheSLABoundaryProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t)
		due := h.m.openedAt.Add(time.Duration(h.m.sla) * time.Minute)
		if h.c.BreachesAt(due.Add(-time.Nanosecond)) || !h.c.BreachesAt(due) || !h.c.BreachesAt(due.Add(time.Nanosecond)) {
			t.Fatalf("breach boundary wrong around %v (opened %v, sla %d)", due, h.m.openedAt, h.m.sla)
		}
		if !h.c.SLADueAt().Equal(due) {
			t.Fatalf("SLADueAt %v, want %v", h.c.SLADueAt(), due)
		}
	})
}

// TestOpenValidationProp: Open accepts exactly the inputs that satisfy every invariant: a single broken field is
// refused with that field's error, and a refused Open yields no case.
func TestOpenValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key, err := shared.NewDedupKey("com.warehouse.wes.x.y.Z", "subj", "SITE-1")
		if err != nil {
			t.Fatalf("key: %v", err)
		}
		in := exceptioncase.OpenInput{
			CaseID: "case-1", Key: key, Severity: shared.SeverityHigh, Queue: "ps-main", SLAMinutes: 30,
			SourceEventID: "ev-1", Payload: []byte(`{}`), At: time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC),
		}
		breakers := map[string]struct {
			mutate func(*exceptioncase.OpenInput)
			want   error
		}{
			"none":     {func(*exceptioncase.OpenInput) {}, nil},
			"caseID":   {func(i *exceptioncase.OpenInput) { i.CaseID = " " }, exceptioncase.ErrBlankCaseID},
			"caseNUL":  {func(i *exceptioncase.OpenInput) { i.CaseID = "case\x00" }, exceptioncase.ErrBlankCaseID},
			"key":      {func(i *exceptioncase.OpenInput) { i.Key = shared.DedupKey{} }, exceptioncase.ErrInvalidDedupKey},
			"severity": {func(i *exceptioncase.OpenInput) { i.Severity = "NOPE" }, exceptioncase.ErrInvalidSeverity},
			"queue":    {func(i *exceptioncase.OpenInput) { i.Queue = "\t" }, exceptioncase.ErrBlankQueue},
			"sla":      {func(i *exceptioncase.OpenInput) { i.SLAMinutes = rapid.Int64Range(-5, 0).Draw(t, "badSLA") }, exceptioncase.ErrInvalidSLA},
			"event":    {func(i *exceptioncase.OpenInput) { i.SourceEventID = "" }, exceptioncase.ErrBlankSourceEventID},
			"payload":  {func(i *exceptioncase.OpenInput) { i.Payload = nil }, exceptioncase.ErrEmptySourcePayload},
			"time":     {func(i *exceptioncase.OpenInput) { i.At = time.Time{} }, exceptioncase.ErrNoTimestamp},
		}
		names := make([]string, 0, len(breakers))
		for n := range breakers {
			names = append(names, n)
		}
		slices.Sort(names)
		name := rapid.SampledFrom(names).Draw(t, "break")
		b := breakers[name]
		b.mutate(&in)
		c, err := exceptioncase.Open(in)
		if b.want == nil {
			if err != nil || c == nil || c.Status() != exceptioncase.StatusOpen || c.Occurrence() != 1 || c.Version() != 1 {
				t.Fatalf("valid input refused or wrong start state: %v %+v", err, c)
			}
			return
		}
		if !errors.Is(err, b.want) || c != nil {
			t.Fatalf("break %q: got (%v, %v), want %v and no case", name, c, err, b.want)
		}
	})
}

// TestOpenOrTouchProp: a fact for an existing case's key touches it (same case, occurrence + 1, no new event); a fact
// for another key is refused and changes nothing; no case at all opens one.
func TestOpenOrTouchProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t)
		in := exceptioncase.OpenInput{
			CaseID: "case-2", Key: h.c.Key(), Severity: shared.SeverityLow, Queue: "q", SLAMinutes: 5,
			SourceEventID: "ev-2", Payload: []byte(`{}`), At: h.now.Add(time.Minute),
		}
		fresh, err := exceptioncase.OpenOrTouch(nil, in)
		if err != nil || fresh.Status() != exceptioncase.StatusOpen || fresh.Occurrence() != 1 {
			t.Fatalf("OpenOrTouch(nil): %v %+v", err, fresh)
		}
		events, occ := len(h.c.DomainEvents()), h.c.Occurrence()
		got, err := exceptioncase.OpenOrTouch(h.c, in)
		if err != nil || got != h.c || got.Occurrence() != occ+1 || len(got.DomainEvents()) != events {
			t.Fatalf("touch path: %v same=%v occ=%d (was %d) events=%d (was %d)", err, got == h.c, got.Occurrence(), occ, len(got.DomainEvents()), events)
		}
		other, err := shared.NewDedupKey("com.warehouse.wes.x.y.Z", "another-subject", "")
		if err != nil {
			t.Fatalf("key: %v", err)
		}
		in.Key = other
		before := h.c.Snapshot()
		if _, err := exceptioncase.OpenOrTouch(h.c, in); !errors.Is(err, exceptioncase.ErrKeyMismatch) || !reflect.DeepEqual(h.c.Snapshot(), before) {
			t.Fatalf("key mismatch: %v, or the case changed", err)
		}
	})
}
