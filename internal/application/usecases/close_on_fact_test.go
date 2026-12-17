package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

const (
	blockedType   = "com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked"
	unblockedType = "com.warehouse.wes.asrs-control.positionblock.StoragePositionUnblocked"
)

func (f fixture) closer() *usecases.AutoResolveOnClosingFact {
	return &usecases.AutoResolveOnClosingFact{
		Processed: memory.NewProcessedEvents(), Cases: f.cases, Events: f.ev, Clock: memory.Clock{T: f.now},
	}
}

func unblock(id, block string) usecases.ClosingFact {
	return usecases.ClosingFact{EventID: id, CaseSourceType: blockedType, Subject: block, ClosingType: unblockedType, Note: "position unblocked"}
}

// A closing fact auto-resolves the open case of its subject, once: the
// redelivered id and a second closing fact are duplicates.
func TestAutoResolveOnClosingFact_ResolvesTheOpenCase(t *testing.T) {
	f := newFixture(t)
	if _, err := (&usecases.DeclareExceptionPolicy{Policies: f.pol, Events: f.ev, Clock: memory.Clock{T: f.now}}).Execute(context.Background(),
		usecases.PolicyDeclaration{SourceType: blockedType, Severity: shared.SeverityHigh, Queue: "asrs", SLAMinutes: 30, Actor: "op-1"}); err != nil {
		t.Fatal(err)
	}
	c, err := f.open.Execute(context.Background(), usecases.Fact{SourceType: blockedType, SourceSubject: "blk-1", SourceEventID: "b-1", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	uc := f.closer()
	out, err := uc.Execute(context.Background(), unblock("u-1", "blk-1"))
	if err != nil || out != usecases.OutcomeApplied {
		t.Fatalf("close: %v %v", out, err)
	}
	got, err := f.cases.FindByID(context.Background(), c.ID())
	if err != nil || got.Status() != exceptioncase.StatusResolved {
		t.Fatalf("case not resolved: %v", err)
	}
	for _, id := range []string{"u-1", "u-2"} {
		if out, err := uc.Execute(context.Background(), unblock(id, "blk-1")); err != nil || out != usecases.OutcomeDuplicate {
			t.Errorf("%s: %v %v, want duplicate", id, out, err)
		}
	}
}

// A closing fact with no case is a no-match: nothing is opened, nothing
// is published (no phantom case).
func TestAutoResolveOnClosingFact_NoCaseIsNoMatch(t *testing.T) {
	f := newFixture(t)
	out, err := f.closer().Execute(context.Background(), unblock("u-1", "blk-9"))
	if err != nil || out != usecases.OutcomeNoMatch {
		t.Fatalf("got %v %v, want no-match", out, err)
	}
	if open, _ := f.cases.ListOpen(context.Background(), "", "", ""); len(open) != 0 {
		t.Errorf("open cases = %d, want 0", len(open))
	}
	if n := len(f.ev.CaseEventNames()); n != 0 {
		t.Errorf("events = %d, want 0", n)
	}
}

func TestAutoResolveOnClosingFact_RejectsAnIncompleteFact(t *testing.T) {
	f := newFixture(t)
	if _, err := f.closer().Execute(context.Background(), unblock("", "blk-1")); !errors.Is(err, usecases.ErrNoEventID) {
		t.Errorf("no event id: %v", err)
	}
	if _, err := f.closer().Execute(context.Background(), unblock("u-1", "")); err == nil {
		t.Error("blank subject must be refused")
	}
}
