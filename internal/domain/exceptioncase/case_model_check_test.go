package exceptioncase_test

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// caseView is every getter of a Case in one comparable value.
type caseView struct {
	ID, Queue, Assignee, SourceEventID, Payload, Code, Root, Note string
	Key                                                           shared.DedupKey
	Status                                                        exceptioncase.Status
	Severity                                                      shared.Severity
	Escalated, Auto                                               bool
	Occurrence, SLA, Version                                      int64
	Opened, LastSeen, Due, ResolvedAt                             time.Time
	Audit                                                         []exceptioncase.AuditEntry
}

func viewOf(c *exceptioncase.Case) caseView {
	return caseView{
		ID: c.ID(), Queue: c.Queue(), Assignee: c.Assignee(), SourceEventID: c.SourceEventID(), Payload: string(c.SourcePayload()),
		Code: c.ResolutionCode(), Root: c.RootCause(), Note: c.Note(), Key: c.Key(), Status: c.Status(), Severity: c.Severity(),
		Escalated: c.Escalated(), Auto: c.AutoResolution() != nil, Occurrence: c.Occurrence(), SLA: c.SLAMinutes(), Version: c.Version(),
		Opened: c.OpenedAt(), LastSeen: c.LastSeenAt(), Due: c.SLADueAt(), ResolvedAt: c.ResolvedAt(), Audit: c.AuditTrail(),
	}
}

// view is what the getters must return for the model. The identity fields are literals from the open input.
func (m *caseModel) view() caseView {
	return caseView{
		ID: pbtCaseID, Queue: m.queue, Assignee: m.assignee, SourceEventID: pbtEventID, Payload: string(m.payload),
		Code: m.code, Root: m.rootCause, Note: m.note, Key: m.key, Status: m.status, Severity: m.severity,
		Escalated: m.escalated, Auto: m.auto != nil, Occurrence: m.occ, SLA: m.sla, Version: m.version,
		Opened: m.openedAt, LastSeen: m.lastSeen, Due: m.due(), ResolvedAt: m.resolvedAt, Audit: m.audit,
	}
}

// snapshot is the persisted form the model expects (Snapshot carries the auto-resolution evidence the unexported
// AutoResolution type hides from this package).
func (m *caseModel) snapshot() exceptioncase.Snapshot {
	s := exceptioncase.Snapshot{
		ID: pbtCaseID, Key: m.key, Status: m.status, Severity: m.severity, Queue: m.queue, Assignee: m.assignee,
		Escalated: m.escalated, Occurrence: m.occ, OpenedAt: m.openedAt, LastSeenAt: m.lastSeen, SLAMinutes: m.sla,
		SourceEventID: pbtEventID, SourcePayload: m.payload, ResolutionCode: m.code, RootCause: m.rootCause, Note: m.note,
		ResolvedAt: m.resolvedAt, Version: m.version, Audit: m.audit,
	}
	if m.auto != nil {
		s.AutoResolved, s.AutoRuleID, s.AutoType, s.AutoEventID = true, m.auto.rule, m.auto.typ, m.auto.id
	}
	return s
}

// compare: every getter, the snapshot and the pending events equal the model's.
func (h *caseHarness) compare(t *rapid.T, op string) {
	if got, want := viewOf(h.c), h.m.view(); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: getters\n got %+v\nwant %+v", op, got, want)
	}
	if got, want := h.c.Snapshot(), h.m.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: snapshot\n got %+v\nwant %+v", op, got, want)
	}
	if got := h.c.DomainEvents(); !reflect.DeepEqual(got, h.m.events) {
		t.Fatalf("%s: events\n got %+v\nwant %+v", op, got, h.m.events)
	}
}

// check is the invariant action: the model comparison, the structural invariants (status in the machine, one audit
// entry per version, audit times non-decreasing, the version never goes back, a resolved case carries a resolution)
// and the Snapshot/Restore round trip of the reachable state.
func (h *caseHarness) check(t *rapid.T) {
	h.compare(t, "check")
	c := h.c
	trail := c.AuditTrail()
	if !c.Status().Valid() || int64(len(trail)) != c.Version() || c.Version() < h.lastVersion || c.Occurrence() < 1 {
		t.Fatalf("invariants: status %q, %d audit entries, version %d (was %d), occurrence %d", c.Status(), len(trail), c.Version(), h.lastVersion, c.Occurrence())
	}
	h.lastVersion = c.Version()
	for i := 1; i < len(trail); i++ {
		if trail[i].At.Before(trail[i-1].At) {
			t.Fatalf("audit time went backwards at %d: %v < %v", i, trail[i].At, trail[i-1].At)
		}
	}
	if (c.Status() == exceptioncase.StatusResolved) == c.ResolvedAt().IsZero() {
		t.Fatalf("status %s with resolvedAt %v", c.Status(), c.ResolvedAt())
	}
	snap := c.Snapshot()
	back, err := exceptioncase.Restore(snap)
	if err != nil {
		t.Fatalf("Restore(Snapshot()) of a reachable state: %v", err)
	}
	if !reflect.DeepEqual(viewOf(back), viewOf(c)) || !reflect.DeepEqual(back.Snapshot(), snap) || len(back.DomainEvents()) != 0 {
		t.Fatalf("snapshot round trip changed the case:\n got %+v\nwant %+v", back.Snapshot(), snap)
	}
}

// TestBreachesAtIsTheSLABoundaryProp: the SLA clock breaches exactly at openedAt + sla_minutes (inclusive) and never
// before, for any open time and budget.
func TestBreachesAtIsTheSLABoundaryProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t, nil)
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
// refused with that field's error, and a refused Open yields no case. OpenManual applies the same rules and only
// accepts a valid operator.
func TestOpenValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key, err := shared.NewDedupKey(pbtType, "subj", "SITE-1")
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
			"eventNUL": {func(i *exceptioncase.OpenInput) { i.SourceEventID = "ev\x00" }, exceptioncase.ErrBlankSourceEventID},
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
		manual := rapid.Bool().Draw(t, "manual")
		actor := rapid.SampledFrom(pbtActors).Draw(t, "actor")
		var c *exceptioncase.Case
		want := b.want
		if manual {
			c, err = exceptioncase.OpenManual(in, actor.v)
			if actor.v.Kind != shared.ActorOperator || !actor.ok {
				want = shared.ErrBlankActor
			}
		} else {
			c, err = exceptioncase.Open(in)
		}
		if want == nil {
			if err != nil || c == nil || c.Status() != exceptioncase.StatusOpen || c.Occurrence() != 1 || c.Version() != 1 {
				t.Fatalf("valid input refused or wrong start state: %v %+v", err, c)
			}
			return
		}
		if !errors.Is(err, want) || c != nil {
			t.Fatalf("break %q (manual %v, actor %+v): got (%v, %v), want %v and no case", name, manual, actor.v, c, err, want)
		}
	})
}

// TestOpenOrTouchProp: no case at all opens one, at version 1 with exactly the ExceptionOpened event.
func TestOpenOrTouchProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCaseHarness(t, nil)
		in := exceptioncase.OpenInput{
			CaseID: "case-2", Key: h.c.Key(), Severity: shared.SeverityLow, Queue: "q", SLAMinutes: 5,
			SourceEventID: "ev-2", Payload: []byte(`{}`), At: h.now.Add(time.Minute),
		}
		fresh, err := exceptioncase.OpenOrTouch(nil, in)
		if err != nil || fresh.Status() != exceptioncase.StatusOpen || fresh.Occurrence() != 1 || fresh.ID() != "case-2" {
			t.Fatalf("OpenOrTouch(nil): %v %+v", err, fresh)
		}
		if evs := fresh.DomainEvents(); len(evs) != 1 || evs[0].EventName() != "ExceptionOpened" || evs[0].CaseVersion() != 1 {
			t.Fatalf("OpenOrTouch(nil) events %+v", evs)
		}
	})
}
