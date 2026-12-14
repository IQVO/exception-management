package usecases_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// overdueFact is the fixture's fact reported overdue past deadline.
func (f fixture) overdueFact(id string, deadline time.Time) usecases.Fact {
	fact := f.fact(id)
	fact.Escalation = &usecases.SourceEscalation{Deadline: deadline}
	return fact
}

// An overdue fact for an open case touches it and escalates it before its
// SLA breaches; a later, milder fact touches it and keeps the flag.
func TestOpenOrTouch_OverdueEscalatesTheOpenCase(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, false)
	ctx := context.Background()
	if _, err := f.open.Execute(ctx, f.fact("ev-1")); err != nil {
		t.Fatal(err)
	}
	c, err := f.open.Execute(ctx, f.overdueFact("ev-2", f.now))
	if err != nil {
		t.Fatalf("overdue: %v", err)
	}
	if c.Occurrence() != 2 || !c.Escalated() || c.Status() != exceptioncase.StatusOpen {
		t.Fatalf("occurrence=%d escalated=%v status=%s, want 2/true/OPEN", c.Occurrence(), c.Escalated(), c.Status())
	}
	if names := f.ev.CaseEventNames(); len(names) != 2 || names[1] != "ExceptionEscalated" {
		t.Fatalf("events = %v, want opened + escalated", names)
	}
	c, err = f.open.Execute(ctx, f.fact("ev-3"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Occurrence() != 3 || !c.Escalated() {
		t.Errorf("a milder fact after the overdue one: occurrence=%d escalated=%v", c.Occurrence(), c.Escalated())
	}
	if again, err := f.open.Execute(ctx, f.overdueFact("ev-4", f.now)); err != nil || again.Occurrence() != 4 {
		t.Fatalf("repeated overdue: %v", err)
	}
	if names := f.ev.CaseEventNames(); len(names) != 2 {
		t.Errorf("events = %v, want no second escalation", names)
	}
}

// An overdue fact with no case opens one already escalated.
func TestOpenOrTouch_OverdueWithNoCaseOpensEscalated(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, false)
	c, err := f.open.Execute(context.Background(), f.overdueFact("ev-1", f.now))
	if err != nil {
		t.Fatal(err)
	}
	if c.Occurrence() != 1 || !c.Escalated() {
		t.Fatalf("occurrence=%d escalated=%v, want 1/true", c.Occurrence(), c.Escalated())
	}
	if names := f.ev.CaseEventNames(); len(names) != 2 || names[0] != "ExceptionOpened" || names[1] != "ExceptionEscalated" {
		t.Fatalf("events = %v", names)
	}
}

// resolvedCase opens the fixture case and resolves it at the fixture's now.
func (f fixture) resolvedCase(t *testing.T) *exceptioncase.Case {
	t.Helper()
	c, err := f.open.Execute(context.Background(), f.fact("ev-1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Resolve("WORK_COMPLETED", "OPERATOR_UNAVAILABLE", "", shared.Actor{Kind: shared.ActorOperator, Name: "op-1"}, f.now); err != nil {
		t.Fatal(err)
	}
	if err := f.cases.Save(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return c
}

// A case resolved BEFORE the deadline the source then missed was closed
// while the risk was only approaching: the overdue fact opens a NEW case,
// escalated, and leaves the resolved one untouched.
func TestOpenOrTouch_OverdueAfterAnEarlyResolutionOpensANewCase(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, false)
	old := f.resolvedCase(t)
	c, err := f.open.Execute(context.Background(), f.overdueFact("ev-2", f.now.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	if c.ID() == old.ID() || c.Status() != exceptioncase.StatusOpen || !c.Escalated() || c.Occurrence() != 1 {
		t.Fatalf("got case %s status=%s escalated=%v occurrence=%d, want a new escalated OPEN case",
			c.ID(), c.Status(), c.Escalated(), c.Occurrence())
	}
	stored, err := f.cases.FindByID(context.Background(), old.ID())
	if err != nil || stored.Status() != exceptioncase.StatusResolved || stored.Occurrence() != 1 {
		t.Fatalf("resolved case changed: %v", err)
	}
}

// A case resolved AT or AFTER the deadline was closed by someone who knew
// it was overdue: the level-triggered re-fire only touches it, so a
// resolved overdue case never re-opens on every sweep pass.
func TestOpenOrTouch_OverdueAfterALateResolutionTouches(t *testing.T) {
	for name, deadline := range map[string]time.Duration{"at": 0, "before": -time.Minute} {
		f := newFixture(t)
		f.declarePolicy(t, false)
		old := f.resolvedCase(t)
		c, err := f.open.Execute(context.Background(), f.overdueFact("ev-2", f.now.Add(deadline)))
		if err != nil {
			t.Fatal(err)
		}
		if c.ID() != old.ID() || c.Status() != exceptioncase.StatusResolved || c.Escalated() || c.Occurrence() != 2 {
			t.Errorf("deadline %s the resolution: case %s status=%s escalated=%v occurrence=%d, want the resolved case touched",
				name, c.ID(), c.Status(), c.Escalated(), c.Occurrence())
		}
	}
}
