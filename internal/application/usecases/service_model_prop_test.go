package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/application/ports"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/exceptionpolicy"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

var svcCtx = context.Background()

// deliver sends a consumed fact: an event id from a small pool (so ids repeat), sometimes no id, sometimes an
// undeclared source type (with a never-reused id: the memory doubles run without a unit of work, so the claim of a
// refused fact is not rolled back the way Postgres rolls it back).
func (h *svcHarness) deliver(t *rapid.T) {
	fact := usecases.Fact{
		SourceType:    srcType,
		SourceSubject: rapid.SampledFrom([]string{"ord-1-line-1", "ord-1-line-2", "ord-2-line-1"}).Draw(t, "subject"),
		SourceEventID: fmt.Sprintf("ev-%d", rapid.IntRange(0, 11).Draw(t, "event")),
		Payload:       []byte(`{"n":1}`),
	}
	switch rapid.IntRange(0, 11).Draw(t, "factKind") {
	case 0:
		fact.SourceEventID = ""
	case 1:
		h.fresh++
		fact.SourceType, fact.SourceEventID = svcOtherType, fmt.Sprintf("undeclared-%d", h.fresh)
	}
	h.apply(t, fact)
}

// redeliver re-sends the previous fact unchanged: the CloudEvents id replay.
func (h *svcHarness) redeliver(t *rapid.T) {
	if h.lastFact == nil {
		return
	}
	h.cov.mark("redelivered")
	h.apply(t, *h.lastFact)
}

func (h *svcHarness) apply(t *rapid.T, fact usecases.Fact) {
	if fact.SourceType != svcOtherType {
		h.lastFact = &fact // an undeclared fact's claim is not rolled back here: never replay it (see deliver)
	}
	out, err := h.consume.Execute(svcCtx, fact)
	switch {
	case fact.SourceEventID == "":
		wantErr(t, "deliver", err, usecases.ErrNoEventID)
		h.cov.mark("noEventID")
		return
	case h.processed[fact.SourceEventID]:
		wantErr(t, "deliver", err, nil)
		if out != usecases.OutcomeDuplicate {
			t.Fatalf("redelivered %s: outcome %s, want duplicate", fact.SourceEventID, out)
		}
		h.cov.mark("duplicate")
		return
	case h.policy[fact.SourceType] == nil:
		wantErr(t, "deliver", err, usecases.ErrPolicyUndeclared)
		h.cov.mark("undeclared")
		return
	}
	wantErr(t, "deliver", err, nil)
	if out != usecases.OutcomeApplied {
		t.Fatalf("fresh fact %s: outcome %s, want applied", fact.SourceEventID, out)
	}
	h.processed[fact.SourceEventID] = true
	c := h.byKey[fact.SourceType+"|"+fact.SourceSubject]
	if c == nil {
		h.opened(t, fact.SourceType, fact.SourceSubject, "")
		h.cov.mark("opened")
		return
	}
	c.occ++
	c.lastSeen = h.clock.t
	h.cov.mark("touched")
	if c.status == exceptioncase.StatusResolved {
		h.cov.mark("touchedResolved")
	}
}

// openManual is the operator lane; retryManual re-sends the previous request with the same Idempotency-Key.
func (h *svcHarness) openManual(t *rapid.T) {
	in := usecases.ManualOpen{
		SourceType:     usecases.ManualExceptionType,
		SourceSubject:  rapid.SampledFrom([]string{"m-1", "m-2"}).Draw(t, "manualSubject"),
		Note:           rapid.SampledFrom([]string{"stuck tote", "stuck tote", ""}).Draw(t, "note"),
		IdempotencyKey: fmt.Sprintf("k-%d", rapid.IntRange(0, 3).Draw(t, "idemKey")),
		Actor:          rapid.SampledFrom([]string{"op-1", "op-1", "op-2", "", "system"}).Draw(t, "manualActor"),
	}
	if rapid.IntRange(0, 9).Draw(t, "manualType") == 0 {
		in.SourceType = srcType
	}
	h.applyManual(t, in)
}

func (h *svcHarness) retryManual(t *rapid.T) {
	if h.lastManual == nil {
		return
	}
	h.cov.mark("manualRetried")
	h.applyManual(t, *h.lastManual)
}

func predictManual(in usecases.ManualOpen, existing *svcCase) (string, error) {
	switch {
	case in.SourceType != usecases.ManualExceptionType:
		return "manualTypeRefused", usecases.ErrManualSourceTypeNotAllowed
	case in.Actor == "" || in.Actor == "system":
		return "manualActorRefused", shared.ErrBlankActor
	case in.Note == "":
		return "manualNoteRefused", usecases.ErrBlankNote
	case existing == nil:
		return "manualOpened", nil
	case existing.manualKey == in.IdempotencyKey:
		return "manualReplay", nil
	}
	return "manualAlreadyOpen", usecases.ErrExceptionAlreadyOpen
}

func (h *svcHarness) applyManual(t *rapid.T, in usecases.ManualOpen) {
	h.lastManual = &in
	existing := h.byKey[in.SourceType+"|"+in.SourceSubject]
	label, want := predictManual(in, existing)
	got, err := h.manual.Execute(svcCtx, in)
	wantErr(t, label, err, want)
	h.cov.mark(label)
	switch label {
	case "manualOpened":
		c := h.opened(t, in.SourceType, in.SourceSubject, in.IdempotencyKey)
		if got.ID() != c.id {
			t.Fatalf("manual open returned %s, stored %s", got.ID(), c.id)
		}
	case "manualReplay":
		if got == nil || got.ID() != existing.id || got.Status() != existing.status {
			t.Fatalf("manual retry returned %v, model %+v", got, existing)
		}
	}
}

// pickCase draws a known case id, or an unknown one.
func (h *svcHarness) pickCase(t *rapid.T) *svcCase {
	if len(h.order) == 0 || rapid.IntRange(0, 7).Draw(t, "unknownCase") == 0 {
		return nil
	}
	return h.order[rapid.IntRange(0, len(h.order)-1).Draw(t, "case")]
}

// predictCommand is the refusal order every operator command shares: the actor, the case, a terminal case.
func predictCommand(actor string, c *svcCase) error {
	switch {
	case actor == "":
		return shared.ErrBlankActor
	case c == nil:
		return ports.ErrNotFound
	case c.status == exceptioncase.StatusResolved:
		return exceptioncase.ErrCaseClosed
	}
	return nil
}

func caseIDOf(c *svcCase) string {
	if c == nil {
		return "case-9999"
	}
	return c.id
}

// command runs one operator command and checks the error and the returned case against the model.
func (h *svcHarness) command(t *rapid.T, name string, c *svcCase, want error, run func(id string) (*exceptioncase.Case, error), apply func()) {
	got, err := run(caseIDOf(c))
	wantErr(t, name, err, want)
	if want != nil {
		h.cov.mark("refused:" + name)
		if errors.Is(want, exceptioncase.ErrCaseClosed) {
			h.cov.mark("closedRefused")
		}
		return
	}
	apply()
	h.cov.mark("ok:" + name)
	if got.ID() != c.id || got.Status() != c.status {
		t.Fatalf("%s returned %s/%s, model %s/%s", name, got.ID(), got.Status(), c.id, c.status)
	}
}

func (h *svcHarness) triage(t *rapid.T) {
	c := h.pickCase(t)
	actor := rapid.SampledFrom([]string{"op-1", "op-2", ""}).Draw(t, "actor")
	sev := rapid.SampledFrom([]shared.Severity{shared.SeverityHigh, shared.SeverityLow, "NOPE"}).Draw(t, "sev")
	queue := rapid.SampledFrom([]string{"ps-main", "ps-2", " "}).Draw(t, "queue")
	want := predictCommand(actor, c)
	switch {
	case want != nil:
	case sev == "NOPE":
		want = exceptioncase.ErrInvalidSeverity
	case queue == " ":
		want = exceptioncase.ErrBlankQueue
	}
	h.command(t, "triage", c, want, func(id string) (*exceptioncase.Case, error) {
		return h.triageUC.Execute(svcCtx, id, sev, queue, actor)
	}, func() {
		if c.status == exceptioncase.StatusOpen {
			c.status = exceptioncase.StatusTriaged
		}
		h.published(c, "ExceptionTriaged")
	})
}

func (h *svcHarness) assign(t *rapid.T) {
	c := h.pickCase(t)
	actor := rapid.SampledFrom([]string{"op-1", "op-2", ""}).Draw(t, "actor")
	who := rapid.SampledFrom([]string{"amy", "bo", ""}).Draw(t, "assignee")
	want := predictCommand(actor, c)
	if want == nil && who == "" {
		want = exceptioncase.ErrBlankAssignee
	}
	h.command(t, "assign", c, want, func(id string) (*exceptioncase.Case, error) {
		return h.assignUC.Execute(svcCtx, id, who, actor)
	}, func() {
		c.status = exceptioncase.StatusAssigned
		h.published(c, "ExceptionAssigned")
	})
}

func (h *svcHarness) resolve(t *rapid.T) {
	c := h.pickCase(t)
	actor := rapid.SampledFrom([]string{"op-1", "op-2", ""}).Draw(t, "actor")
	code := rapid.SampledFrom([]string{"FIXED", "FIXED", "fixed"}).Draw(t, "code")
	want := predictCommand(actor, c)
	if want == nil && code == "fixed" {
		want = exceptioncase.ErrInvalidResolutionCode
	}
	h.command(t, "resolve", c, want, func(id string) (*exceptioncase.Case, error) {
		return h.resolveUC.Execute(svcCtx, id, code, "ROOT_CAUSE", "", actor)
	}, func() {
		c.status, c.code = exceptioncase.StatusResolved, code
		h.published(c, "ExceptionResolved")
	})
}

// correlate sends an order correlation: an id from a pool that shares the namespace with the facts ("ev-0"), the
// rule's type or another one, an order with or without open cases.
func (h *svcHarness) correlate(t *rapid.T) {
	fact := usecases.CorrelatedFact{
		CorrelatedType:    rapid.SampledFrom([]string{repromised, repromised, "com.warehouse.wes.order-management.order.OrderCancelled"}).Draw(t, "corrType"),
		CorrelatedOrderID: rapid.SampledFrom([]string{"ord-1", "ord-2", "ord-3"}).Draw(t, "corrOrder"),
		CorrelatedEventID: rapid.SampledFrom([]string{"corr-0", "corr-1", "corr-2", "corr-3", "corr-4", "ev-0", ""}).Draw(t, "corrEvent"),
	}
	closed, out, err := h.correlUC.Execute(svcCtx, fact)
	switch {
	case fact.CorrelatedEventID == "":
		wantErr(t, "correlate", err, usecases.ErrNoEventID)
		return
	case h.processed[fact.CorrelatedEventID]:
		wantErr(t, "correlate", err, nil)
		if closed != 0 || out != usecases.OutcomeDuplicate {
			t.Fatalf("replayed correlation %s: %d closed, %s", fact.CorrelatedEventID, closed, out)
		}
		h.cov.mark("corrDuplicate")
		return
	}
	wantErr(t, "correlate", err, nil)
	h.processed[fact.CorrelatedEventID] = true
	want, wantOut := h.autoResolveModel(fact), usecases.OutcomeNoMatch
	if want > 0 {
		wantOut = usecases.OutcomeApplied
	}
	if closed != want || out != wantOut {
		t.Fatalf("correlation %+v: %d closed (%s), model %d (%s)", fact, closed, out, want, wantOut)
	}
	h.cov.mark("corr:" + string(out))
}

// autoResolveModel closes, in open order, every open case whose current policy has a rule on the fact's type, whose
// subject is a work unit of the fact's order, and whose last occurrence is within the window (inclusive).
func (h *svcHarness) autoResolveModel(fact usecases.CorrelatedFact) int {
	closed := 0
	for _, c := range h.order {
		p := h.policy[c.typ]
		if c.status == exceptioncase.StatusResolved || p.within == 0 || fact.CorrelatedType != repromised ||
			svcOrderOf[c.subject] != fact.CorrelatedOrderID || h.clock.t.After(c.lastSeen.Add(time.Duration(p.within)*time.Minute)) {
			continue
		}
		c.status, c.code = exceptioncase.StatusResolved, "AUTO_RESOLVED"
		h.published(c, "ExceptionAutoResolved")
		closed++
	}
	return closed
}

// sweep flags, in open order, every open, unescalated case whose SLA is due (inclusive).
func (h *svcHarness) sweep(t *rapid.T) {
	flagged, err := h.sweepUC.Execute(svcCtx)
	wantErr(t, "sweep", err, nil)
	var want []string
	for _, c := range h.order {
		if c.status == exceptioncase.StatusResolved || c.escalated || h.clock.t.Before(c.openedAt.Add(time.Duration(c.sla)*time.Minute)) {
			continue
		}
		c.escalated = true
		want = append(want, c.id)
		h.published(c, "ExceptionEscalated")
		h.cov.mark("escalated")
	}
	got := make([]string, 0, len(flagged))
	for _, c := range flagged {
		got = append(got, c.ID())
	}
	if len(got)+len(want) > 0 && !reflect.DeepEqual(got, want) {
		t.Fatalf("sweep flagged %v, model %v", got, want)
	}
}

// redeclare declares the next version of the fact policy (a valid one, or one the rules refuse).
func (h *svcHarness) redeclare(t *rapid.T) {
	in := usecases.PolicyDeclaration{
		SourceType: srcType, Severity: shared.SeverityHigh, Queue: "ps-main",
		SLAMinutes: rapid.SampledFrom([]int64{1, 5, 30, 0}).Draw(t, "sla"),
		Actor:      rapid.SampledFrom([]string{"op-1", "op-1", ""}).Draw(t, "declActor"),
	}
	if rapid.Bool().Draw(t, "rule") {
		in.AutoResolveOn, in.WithinMinutes = repromised, rapid.SampledFrom([]int64{1, 10, 60, 0}).Draw(t, "within")
	}
	var want error
	switch {
	case in.Actor == "":
		want = shared.ErrBlankActor
	case in.AutoResolveOn != "" && in.WithinMinutes < 1, in.SLAMinutes < 1:
		want = exceptionpolicy.ErrInvalidSLA
	}
	p, err := h.declare.Execute(svcCtx, in)
	wantErr(t, "redeclare", err, want)
	if want != nil {
		h.cov.mark("refused:redeclare")
		return
	}
	h.policyDeclared(in)
	h.cov.mark("ok:redeclare")
	if p.Version() != h.policy[srcType].version {
		t.Fatalf("redeclared version %d, model %d", p.Version(), h.policy[srcType].version)
	}
}

func (h *svcHarness) advance(t *rapid.T) {
	h.clock.t = h.clock.t.Add(time.Duration(rapid.SampledFrom([]int{0, 1, 5, 30, 90}).Draw(t, "advanceMin")) * time.Minute)
}

// check compares the store and the wire with the model.
func (h *svcHarness) check(t *rapid.T) {
	if !reflect.DeepEqual(h.pub.wire, h.wire) {
		t.Fatalf("published\n got %v\nwant %v", h.pub.wire, h.wire)
	}
	open := 0
	for _, m := range h.order {
		c, err := h.cases.FindByID(svcCtx, m.id)
		if err != nil {
			t.Fatalf("case %s: %v", m.id, err)
		}
		k := c.Key()
		got := svcCase{id: c.ID(), typ: k.SourceType, subject: k.SourceSubject, manualKey: m.manualKey, status: c.Status(), escalated: c.Escalated(),
			occ: c.Occurrence(), sla: c.SLAMinutes(), openedAt: c.OpenedAt(), lastSeen: c.LastSeenAt(), code: c.ResolutionCode()}
		if got != *m {
			t.Fatalf("stored case\n got %+v\nwant %+v", got, *m)
		}
		if m.status != exceptioncase.StatusResolved {
			open++
		}
	}
	list, err := h.cases.ListOpen(svcCtx, "", "", "")
	if err != nil || len(list) != open {
		t.Fatalf("%d open cases listed (%v), model %d", len(list), err, open)
	}
	p, err := h.policies.Get(svcCtx, srcType)
	if err != nil || p.Version() != h.policy[srcType].version || p.SLAMinutes() != h.policy[srcType].sla {
		t.Fatalf("policy %v (%v), model %+v", p, err, h.policy[srcType])
	}
}

func (h *svcHarness) state() string {
	n := 0
	for _, c := range h.order {
		if c.status == exceptioncase.StatusResolved {
			n++
		}
	}
	return fmt.Sprintf("cases=%d,resolved=%d", min(len(h.order), 2), min(n, 1))
}

func runServiceModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newSvcHarness(t, cov)
		h.check(t)
		cov.repeat(t, map[string]func(*rapid.T){
			"deliver": h.deliver, "redeliver": h.redeliver, "openManual": h.openManual, "retryManual": h.retryManual,
			"triage": h.triage, "assign": h.assign, "resolve": h.resolve, "correlate": h.correlate,
			"sweep": h.sweep, "redeclare": h.redeclare, "advance": h.advance,
		}, h.check, h.state)
	})
}

// TestServiceModelProp drives the use cases over the in-memory adapters with random facts, redeliveries, manual
// opens and their retries, operator commands (valid, refused, on unknown and on resolved cases), correlations, SLA
// sweeps, policy redeclarations and clock moves, and checks every step against the model: a replayed CloudEvents id
// or Idempotency-Key changes nothing and publishes nothing, one case per dedup key for its whole life, every refusal
// is the documented error, and the CloudEvents on the wire (type, subject, count and order) are exactly the model's.
func TestServiceModelProp(t *testing.T) { runServiceModel(t, nil) }

// TestServiceModelPropCoverage: at rapid's default 100 checks the generators reach every outcome of every use case.
func TestServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runServiceModel(t, cov)
	cov.require(t, "opened", "touched", "touchedResolved", "duplicate", "undeclared", "noEventID", "redelivered",
		"manualOpened", "manualReplay", "manualAlreadyOpen", "manualTypeRefused", "manualActorRefused", "manualNoteRefused", "manualRetried",
		"ok:triage", "refused:triage", "ok:assign", "refused:assign", "ok:resolve", "refused:resolve", "closedRefused",
		"corr:applied", "corr:no-match", "corrDuplicate", "escalated", "ok:redeclare", "refused:redeclare",
		"cases=2,resolved=1")
}
