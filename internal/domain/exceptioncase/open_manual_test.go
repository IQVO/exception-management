package exceptioncase

import (
	"errors"
	"testing"

	"github.com/claudioed/exception-management/internal/domain/shared"
)

func operatorAmy(t *testing.T) shared.Actor {
	t.Helper()
	a, err := shared.Operator("ops-amy")
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// Invariant (ADR 0017): a manually opened case is an ordinary OPEN case at
// version 1 whose OPENED audit entry and ExceptionOpened event name the
// operator, not the system.
func TestOpenManualRecordsTheOperatorAsTheActor(t *testing.T) {
	t.Parallel()
	amy := operatorAmy(t)
	c, err := OpenManual(testOpenInput(), amy)
	if err != nil {
		t.Fatalf("OpenManual: %v", err)
	}
	if c.Status() != StatusOpen || c.Version() != 1 || c.Occurrence() != 1 {
		t.Fatalf("status=%s version=%d occurrence=%d", c.Status(), c.Version(), c.Occurrence())
	}
	audit := c.AuditTrail()
	if len(audit) != 1 || audit[0].Action != ActionOpened || audit[0].Actor != amy {
		t.Fatalf("audit = %+v, want one OPENED entry by %v", audit, amy)
	}
	events := c.DomainEvents()
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	opened, ok := events[0].(ExceptionOpened)
	if !ok {
		t.Fatalf("event = %T, want ExceptionOpened", events[0])
	}
	if opened.Actor != amy {
		t.Errorf("event actor = %v, want %v", opened.Actor, amy)
	}
}

// Invariant: a fact-driven Open still records the system as the actor, on
// the audit entry and on the event.
func TestOpenRecordsTheSystemAsTheActorOnTheEvent(t *testing.T) {
	t.Parallel()
	c := openedCase(t)
	opened, ok := c.DomainEvents()[0].(ExceptionOpened)
	if !ok {
		t.Fatalf("event = %T", c.DomainEvents()[0])
	}
	if opened.Actor != shared.System() {
		t.Errorf("event actor = %v, want system", opened.Actor)
	}
}

// Invariant: OpenManual shares Open's validation, and refuses an actor that
// cannot be recorded (the zero actor, a blank operator).
func TestOpenManualRejectsInvalidInputAndActor(t *testing.T) {
	t.Parallel()
	in := testOpenInput()
	in.SourceEventID = " "
	if _, err := OpenManual(in, operatorAmy(t)); !errors.Is(err, ErrBlankSourceEventID) {
		t.Errorf("blank source event id: err = %v, want ErrBlankSourceEventID", err)
	}
	in = testOpenInput()
	in.Payload = nil
	if _, err := OpenManual(in, operatorAmy(t)); !errors.Is(err, ErrEmptySourcePayload) {
		t.Errorf("empty payload: err = %v, want ErrEmptySourcePayload", err)
	}
	for name, actor := range map[string]shared.Actor{
		"zero actor":     {},
		"blank operator": {Kind: shared.ActorOperator, Name: " "},
		"system":         shared.System(),
		"policy":         {Kind: shared.ActorPolicy, Name: "rule-1"},
	} {
		if _, err := OpenManual(testOpenInput(), actor); !errors.Is(err, shared.ErrBlankActor) {
			t.Errorf("%s: err = %v, want ErrBlankActor", name, err)
		}
	}
}
