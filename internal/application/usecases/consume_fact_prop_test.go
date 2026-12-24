package usecases_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

const pbtSourceType = "com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed"

// consumeHarness drives ConsumeFact against a model of the dedupe rules: an event id is applied at most once for the
// whole service (a redelivery is a Duplicate and changes nothing), one case exists per dedup key for the key's whole
// life (a later fact touches it, open or resolved, never opens a second one), and the occurrence counts the applied
// facts of that key.
type consumeHarness struct {
	consume   *usecases.ConsumeFact
	resolve   *usecases.ResolveException
	cases     *memory.Cases
	processed map[string]bool
	occ       map[string]int64 // subject -> applied facts
	resolved  map[string]bool  // subject -> its case was resolved
}

func newConsumeHarness(t *rapid.T) *consumeHarness {
	now := time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC)
	cases, pol, ev := memory.NewCases(), memory.NewPolicies(), &memory.Events{}
	declare := &usecases.DeclareExceptionPolicy{Policies: pol, Events: ev, Clock: memory.Clock{T: now}}
	if _, err := declare.Execute(context.Background(), usecases.PolicyDeclaration{SourceType: pbtSourceType, Severity: "HIGH", Queue: "ps-main", SLAMinutes: 30, Actor: "op-1"}); err != nil {
		t.Fatalf("declare: %v", err)
	}
	open := &usecases.OpenOrTouchException{Cases: cases, Policies: pol, Events: ev, IDs: memory.NewIDGen(), Clock: memory.Clock{T: now}}
	return &consumeHarness{
		consume:   &usecases.ConsumeFact{Processed: memory.NewProcessedEvents(), OpenOrTouch: open},
		resolve:   &usecases.ResolveException{Cases: cases, Events: ev, Clock: memory.Clock{T: now}},
		cases:     cases,
		processed: map[string]bool{}, occ: map[string]int64{}, resolved: map[string]bool{},
	}
}

func (h *consumeHarness) key(t *rapid.T, subject string) shared.DedupKey {
	k, err := shared.NewDedupKey(pbtSourceType, subject, "")
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	return k
}

func (h *consumeHarness) deliver(t *rapid.T) {
	subject := fmt.Sprintf("subj-%d", rapid.IntRange(0, 2).Draw(t, "subject"))
	event := fmt.Sprintf("ev-%d", rapid.IntRange(0, 5).Draw(t, "event"))
	out, err := h.consume.Execute(context.Background(), usecases.Fact{
		SourceType: pbtSourceType, SourceSubject: subject, SourceEventID: event, Payload: []byte(`{"n":1}`),
	})
	if err != nil {
		t.Fatalf("Execute(%s, %s): %v", subject, event, err)
	}
	want := usecases.OutcomeApplied
	if h.processed[event] {
		want = usecases.OutcomeDuplicate
	}
	if out != want {
		t.Fatalf("Execute(%s, %s) = %s, want %s", subject, event, out, want)
	}
	if want == usecases.OutcomeApplied {
		h.processed[event] = true
		h.occ[subject]++
	}
}

// resolveOne resolves the open case of a subject that has one.
func (h *consumeHarness) resolveOne(t *rapid.T) {
	var open []string
	for s, n := range h.occ {
		if n > 0 && !h.resolved[s] {
			open = append(open, s)
		}
	}
	slices.Sort(open) // map order is random: keep the draw reproducible
	if len(open) == 0 {
		t.Skip("no open case")
	}
	subject := rapid.SampledFrom(open).Draw(t, "openSubject")
	c, err := h.cases.FindOpenByDedupKey(context.Background(), h.key(t, subject))
	if err != nil {
		t.Fatalf("find %s: %v", subject, err)
	}
	if _, err := h.resolve.Execute(context.Background(), c.ID(), "FIXED", "ROOT_CAUSE", "done", "op-1"); err != nil {
		t.Fatalf("resolve %s: %v", subject, err)
	}
	h.resolved[subject] = true
}

func (h *consumeHarness) check(t *rapid.T) {
	total := 0
	for subject, n := range h.occ {
		if n == 0 {
			continue
		}
		total++
		c, err := h.cases.FindOpenByDedupKey(context.Background(), h.key(t, subject))
		if err != nil {
			t.Fatalf("no case for %s although %d facts were applied: %v", subject, n, err)
		}
		if c.Occurrence() != n {
			t.Fatalf("%s: occurrence %d, model %d applied facts", subject, c.Occurrence(), n)
		}
		if h.resolved[subject] != (c.Status() == exceptioncase.StatusResolved) {
			t.Fatalf("%s: status %s, model resolved=%v", subject, c.Status(), h.resolved[subject])
		}
	}
	all, err := (&usecases.ListOpenExceptions{Cases: h.cases}).Execute(context.Background(), "", "", "", "")
	if err != nil || len(all) != total {
		t.Fatalf("%d cases in the store (%v), want one per subject = %d", len(all), err, total)
	}
}

// TestConsumeFactDedupeProp feeds random (subject, event id) facts, redeliveries and resolutions through ConsumeFact
// and checks the dedupe rules against the model: an event id is applied once service-wide, redeliveries are
// Duplicates that change nothing, one case per dedup key for its whole life, occurrence = applied facts, and a
// resolved case stays resolved while still counting later occurrences.
func TestConsumeFactDedupeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newConsumeHarness(t)
		t.Repeat(map[string]func(*rapid.T){
			"deliver": h.deliver,
			"resolve": h.resolveOne,
			"":        h.check,
		})
	})
}
