package usecases_test

import (
	"context"
	"testing"

	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// decisionFact is the fixture's fact marked as a separate decision per
// emission: a resolved case never swallows it, and a touch records its
// payload.
func (f fixture) decisionFact(id, payload string) usecases.Fact {
	fact := f.fact(id)
	fact.Payload = []byte(payload)
	fact.SupersedeResolved = true
	fact.RefreshPayload = true
	return fact
}

// A separate-decision fact on an OPEN case touches it and records the
// latest payload; after the case is RESOLVED, the next one opens a new case.
func TestOpenOrTouch_SeparateDecisionTouchesOpenAndSupersedesResolved(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, false)
	ctx := context.Background()
	first, err := f.open.Execute(ctx, f.decisionFact("ev-1", `{"q":3}`))
	if err != nil {
		t.Fatal(err)
	}
	touched, err := f.open.Execute(ctx, f.decisionFact("ev-2", `{"q":7}`))
	if err != nil {
		t.Fatal(err)
	}
	if touched.ID() != first.ID() || touched.Occurrence() != 2 || string(touched.SourcePayload()) != `{"q":7}` {
		t.Fatalf("open case: id=%s occurrence=%d payload=%s, want the same case touched with the latest payload",
			touched.ID(), touched.Occurrence(), touched.SourcePayload())
	}
	f.resolveAndSave(t, touched)
	next, err := f.open.Execute(ctx, f.decisionFact("ev-3", `{"q":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if next.ID() == first.ID() || next.Status() != exceptioncase.StatusOpen || next.Occurrence() != 1 || string(next.SourcePayload()) != `{"q":1}` {
		t.Fatalf("after resolution: id=%s status=%s occurrence=%d, want a new OPEN case", next.ID(), next.Status(), next.Occurrence())
	}
	old, err := f.cases.FindByID(ctx, first.ID())
	if err != nil || old.Status() != exceptioncase.StatusResolved || old.Occurrence() != 2 {
		t.Fatalf("the resolved case changed: %v", err)
	}
}

// A plain fact keeps today's rules: the touch leaves the opening payload
// frozen, and a fact after resolution touches the resolved case.
func TestOpenOrTouch_PlainFactKeepsTheFrozenPayloadAndTheResolvedCase(t *testing.T) {
	f := newFixture(t)
	f.declarePolicy(t, false)
	ctx := context.Background()
	c := f.resolvedCase(t)
	again, err := f.open.Execute(ctx, f.fact("ev-2"))
	if err != nil {
		t.Fatal(err)
	}
	if again.ID() != c.ID() || again.Status() != exceptioncase.StatusResolved || string(again.SourcePayload()) != `{"a":1}` {
		t.Fatalf("plain fact: id=%s status=%s payload=%s", again.ID(), again.Status(), again.SourcePayload())
	}
}

// resolveAndSave resolves c at the fixture's now and stores it.
func (f fixture) resolveAndSave(t *testing.T, c *exceptioncase.Case) {
	t.Helper()
	if err := c.Resolve("WORK_COMPLETED", "OPERATOR_UNAVAILABLE", "", shared.Actor{Kind: shared.ActorOperator, Name: "op-1"}, f.now); err != nil {
		t.Fatal(err)
	}
	if err := f.cases.Save(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}
