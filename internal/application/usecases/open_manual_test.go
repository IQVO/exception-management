package usecases_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

func (f fixture) manual(t *testing.T) (*usecases.OpenManualException, *recordingMetrics) {
	t.Helper()
	m := &recordingMetrics{}
	uc := &usecases.OpenManualException{Cases: f.cases, Policies: f.pol, Events: f.ev, IDs: f.ids, Clock: memory.Clock{T: f.now}, Metrics: m}
	decl := &usecases.DeclareExceptionPolicy{Policies: f.pol, Events: f.ev, Clock: memory.Clock{T: f.now}}
	if _, err := decl.Execute(context.Background(), usecases.PolicyDeclaration{
		SourceType: usecases.ManualExceptionType, Severity: shared.SeverityMedium, Queue: "ps-manual", SLAMinutes: 120, Actor: "op-1",
	}); err != nil {
		t.Fatalf("declare manual policy: %v", err)
	}
	return uc, m
}

func manualIn(key string) usecases.ManualOpen {
	return usecases.ManualOpen{
		SourceType: usecases.ManualExceptionType, SourceSubject: "bin-A-12", SiteID: "SIM1",
		Note: "pallet found split across two bins", IdempotencyKey: key, Actor: "ops-amy",
	}
}

func TestOpenManualOpensUnderThePolicyAndRecordsTheOperator(t *testing.T) {
	f := newFixture(t)
	uc, m := f.manual(t)

	c, err := uc.Execute(context.Background(), manualIn("k-1"))
	if err != nil {
		t.Fatalf("open manual: %v", err)
	}
	if c.Status() != exceptioncase.StatusOpen || c.Severity() != shared.SeverityMedium || c.Queue() != "ps-manual" || c.SLAMinutes() != 120 {
		t.Fatalf("not opened under the policy: %s %s %s %d", c.Status(), c.Severity(), c.Queue(), c.SLAMinutes())
	}
	if trail := c.AuditTrail(); len(trail) != 1 || trail[0].Actor.String() != "ops-amy" {
		t.Fatalf("audit = %+v, want OPENED by ops-amy", trail)
	}
	var payload map[string]any
	if err := json.Unmarshal(c.SourcePayload(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["manual"] != true || payload["opened_by"] != "ops-amy" || payload["note"] != "pallet found split across two bins" {
		t.Fatalf("payload = %v", payload)
	}
	if names := f.ev.CaseEventNames(); len(names) != 1 || names[0] != "ExceptionOpened" {
		t.Fatalf("events = %v", names)
	}
	m.only(t, "opened/MEDIUM")
}

func TestOpenManualKeepsTheOperatorDetails(t *testing.T) {
	f := newFixture(t)
	uc, _ := f.manual(t)
	in := manualIn("k-1")
	in.Details = json.RawMessage(`{"bin":"A-12"}`)
	c, err := uc.Execute(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]map[string]any
	_ = json.Unmarshal(c.SourcePayload(), &payload)
	if payload["details"]["bin"] != "A-12" {
		t.Fatalf("payload = %s", c.SourcePayload())
	}
	in.Details = json.RawMessage(`[1]`)
	in.IdempotencyKey = "k-2"
	in.SourceSubject = "bin-B"
	if _, err := uc.Execute(context.Background(), in); !errors.Is(err, exceptioncase.ErrEmptySourcePayload) {
		t.Fatalf("non-object details: err = %v", err)
	}
}

func TestOpenManualRetryWithTheSameKeyReplaysTheCase(t *testing.T) {
	f := newFixture(t)
	uc, m := f.manual(t)
	first, err := uc.Execute(context.Background(), manualIn("k-1"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := uc.Execute(context.Background(), manualIn("k-1"))
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if again.ID() != first.ID() || len(f.ev.CaseEventNames()) != 1 {
		t.Fatalf("retry opened again: %s vs %s, events %v", again.ID(), first.ID(), f.ev.CaseEventNames())
	}
	if got := m.calls[len(m.calls)-1]; got != "replayed/MEDIUM" {
		t.Fatalf("last metric = %s", got)
	}
}

func TestOpenManualRefusesAnOpenCaseWithoutTouchingIt(t *testing.T) {
	f := newFixture(t)
	uc, m := f.manual(t)
	first, err := uc.Execute(context.Background(), manualIn("k-1"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = uc.Execute(context.Background(), manualIn("k-2"))
	if !errors.Is(err, usecases.ErrExceptionAlreadyOpen) {
		t.Fatalf("err = %v, want ErrExceptionAlreadyOpen", err)
	}
	got, _ := f.cases.FindByID(context.Background(), first.ID())
	if got.Occurrence() != 1 || len(f.ev.CaseEventNames()) != 1 {
		t.Fatalf("the open case was touched: occurrence %d, events %v", got.Occurrence(), f.ev.CaseEventNames())
	}
	if last := m.calls[len(m.calls)-1]; last != "rejected/exception-already-open" {
		t.Fatalf("last metric = %s", last)
	}
}

func TestOpenManualRefusals(t *testing.T) {
	cases := []struct {
		name   string
		mut    func(*usecases.ManualOpen)
		want   error
		metric string
	}{
		{"a producer's type", func(in *usecases.ManualOpen) { in.SourceType = srcType }, usecases.ErrManualSourceTypeNotAllowed, "rejected/manual-source-type-not-allowed"},
		{"blank actor", func(in *usecases.ManualOpen) { in.Actor = " " }, shared.ErrBlankActor, "rejected/invalid-actor"},
		{"the system as actor", func(in *usecases.ManualOpen) { in.Actor = "System" }, shared.ErrBlankActor, "rejected/invalid-actor"},
		{"blank note", func(in *usecases.ManualOpen) { in.Note = " " }, usecases.ErrBlankNote, "rejected/invalid-fact"},
		{"blank subject", func(in *usecases.ManualOpen) { in.SourceSubject = "" }, shared.ErrBlankSourceSubject, "rejected/invalid-fact"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			uc, m := f.manual(t)
			in := manualIn("k-1")
			tc.mut(&in)
			if _, err := uc.Execute(context.Background(), in); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			m.only(t, tc.metric)
		})
	}
}

func TestOpenManualWithoutAPolicyIsUndeclared(t *testing.T) {
	f := newFixture(t)
	uc := &usecases.OpenManualException{Cases: f.cases, Policies: f.pol, Events: f.ev, IDs: f.ids, Clock: memory.Clock{T: f.now}}
	if _, err := uc.Execute(context.Background(), manualIn("k-1")); !errors.Is(err, usecases.ErrPolicyUndeclared) {
		t.Fatalf("err = %v, want ErrPolicyUndeclared", err)
	}
}
