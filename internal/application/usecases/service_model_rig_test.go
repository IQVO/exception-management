package usecases_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/adapters/kafka/cloudevents"
	outkafka "github.com/claudioed/exception-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/outbox"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/exceptionpolicy"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// The service model test (STANDARD section 2.8): the real use cases (ConsumeFact, ConsumeCorrelation,
// OpenManualException, Triage/Assign/Resolve, SweepSLABreaches, DeclareExceptionPolicy) over the in-memory
// adapters, against a model of the documented rules (ADR 0002, 0017). The two idempotency keys of the service are
// the CloudEvents id of a consumed fact (a redelivery is a Duplicate that changes nothing and publishes nothing) and
// the Idempotency-Key of a manual open (a retry returns the same case and publishes nothing). Every published fact
// goes through the real outbox encoder and the CloudEvents decoder, and the model predicts the exact list of
// (type, subject) on the wire.

const (
	svcOtherType = "com.warehouse.wes.other.ctx.Undeclared"
	svcTypeBase  = "com.warehouse.wes.exception-management."
)

// svcOrderOf is the model's own work-unit table: the order a fact subject is about ("" = not a work unit).
var svcOrderOf = map[string]string{"ord-1-line-1": "ord-1", "ord-1-line-2": "ord-1", "ord-2-line-1": "ord-2", "m-1": "", "m-2": ""}

type svcClock struct{ t time.Time }

func (c *svcClock) Now() time.Time { return c.t }

// svcWire is one published CloudEvent as a consumer sees it.
type svcWire struct{ Type, Subject string }

// svcPublisher is the EventPublisher the use cases write to: each fact is mapped to an outbox row, encoded by the
// real Kafka encoder (integration + analytics twins) and decoded back as CloudEvents 1.0.
type svcPublisher struct {
	n    int
	wire []svcWire
}

func (p *svcPublisher) PublishCaseEvents(_ context.Context, events ...exceptioncase.Event) error {
	for _, e := range events {
		if err := p.encode("exceptioncase", e.EventName(), e.CaseID(), e.OccurredAt()); err != nil {
			return err
		}
	}
	return nil
}

func (p *svcPublisher) PublishPolicyDeclared(_ context.Context, d exceptionpolicy.PolicyDeclared) error {
	return p.encode("exceptionpolicy", d.EventName(), d.SourceType(), d.OccurredAt())
}

func (p *svcPublisher) encode(entity, event, subject string, at time.Time) error {
	p.n++
	msgs, err := outkafka.Encode(outbox.Fact{
		EventID: fmt.Sprintf("out-%d", p.n), Entity: entity, Event: event, AggregateID: subject, OccurredAt: at.UTC(),
		Data: json.RawMessage(`{}`),
	})
	if err != nil || len(msgs) != 2 {
		return fmt.Errorf("encode %s.%s: %d messages, %w", entity, event, len(msgs), err)
	}
	var first svcWire
	for i, m := range msgs {
		e, err := cloudevents.Decode(m.Value)
		if err != nil {
			return fmt.Errorf("decode %s.%s: %w", entity, event, err)
		}
		w := svcWire{Type: e.Type(), Subject: e.Subject()}
		if i == 0 {
			first = w
		} else if w != first || e.ID() != msgs[0].EventID {
			return fmt.Errorf("analytics twin %+v differs from %+v", w, first)
		}
	}
	p.wire = append(p.wire, first)
	return nil
}

// svcCase is the model of one stored case.
type svcCase struct {
	id, typ, subject, manualKey string
	status                      exceptioncase.Status
	escalated                   bool
	occ, sla                    int64
	openedAt, lastSeen          time.Time
	code                        string
}

// svcPolicy is the model of the current policy version of a source type (within 0 = no auto-resolve rule).
type svcPolicy struct{ version, sla, within int64 }

type svcHarness struct {
	clock     *svcClock
	pub       *svcPublisher
	cases     *memory.Cases
	policies  *memory.Policies
	consume   *usecases.ConsumeFact
	correlUC  *usecases.ConsumeCorrelation
	manual    *usecases.OpenManualException
	declare   *usecases.DeclareExceptionPolicy
	triageUC  *usecases.TriageException
	assignUC  *usecases.AssignException
	resolveUC *usecases.ResolveException
	sweepUC   *usecases.SweepSLABreaches

	policy     map[string]*svcPolicy
	byKey      map[string]*svcCase
	order      []*svcCase
	processed  map[string]bool
	wire       []svcWire
	lastFact   *usecases.Fact
	lastManual *usecases.ManualOpen
	fresh      int
	cov        *modelCoverage
}

func newSvcHarness(t *rapid.T, cov *modelCoverage) *svcHarness {
	clock := &svcClock{t: time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC)}
	pub, cases, pol, ids, processed := &svcPublisher{}, memory.NewCases(), memory.NewPolicies(), memory.NewIDGen(), memory.NewProcessedEvents()
	open := &usecases.OpenOrTouchException{Cases: cases, Policies: pol, Events: pub, IDs: ids, Clock: clock}
	h := &svcHarness{
		clock: clock, pub: pub, cases: cases, policies: pol,
		consume:   &usecases.ConsumeFact{Processed: processed, OpenOrTouch: open},
		correlUC:  &usecases.ConsumeCorrelation{Processed: processed, AutoResolve: &usecases.AutoResolveOnCorrelation{Cases: cases, Policies: pol, Events: pub, Clock: clock}},
		manual:    &usecases.OpenManualException{Cases: cases, Policies: pol, Events: pub, IDs: ids, Clock: clock},
		declare:   &usecases.DeclareExceptionPolicy{Policies: pol, Events: pub, Clock: clock},
		triageUC:  &usecases.TriageException{Cases: cases, Events: pub, Clock: clock},
		assignUC:  &usecases.AssignException{Cases: cases, Events: pub, Clock: clock},
		resolveUC: &usecases.ResolveException{Cases: cases, Events: pub, Clock: clock},
		sweepUC:   &usecases.SweepSLABreaches{Cases: cases, Events: pub, Clock: clock},
		policy:    map[string]*svcPolicy{}, byKey: map[string]*svcCase{}, processed: map[string]bool{}, cov: cov,
	}
	h.seedPolicy(t, usecases.PolicyDeclaration{SourceType: usecases.ManualExceptionType, Severity: shared.SeverityMedium, Queue: "ps-manual", SLAMinutes: 30, Actor: "op-1"})
	in := usecases.PolicyDeclaration{SourceType: srcType, Severity: shared.SeverityHigh, Queue: "ps-main", SLAMinutes: rapid.SampledFrom([]int64{1, 5, 30}).Draw(t, "sla0"), Actor: "op-1"}
	if rapid.Bool().Draw(t, "rule0") {
		in.AutoResolveOn, in.WithinMinutes = repromised, rapid.SampledFrom([]int64{1, 10, 60}).Draw(t, "within0")
	}
	h.seedPolicy(t, in)
	return h
}

func (h *svcHarness) seedPolicy(t *rapid.T, in usecases.PolicyDeclaration) {
	if _, err := h.declare.Execute(context.Background(), in); err != nil {
		t.Fatalf("declare %s: %v", in.SourceType, err)
	}
	h.policyDeclared(in)
}

func (h *svcHarness) policyDeclared(in usecases.PolicyDeclaration) {
	p := h.policy[in.SourceType]
	if p == nil {
		p = &svcPolicy{}
		h.policy[in.SourceType] = p
	}
	p.version++
	p.sla, p.within = in.SLAMinutes, 0
	if in.AutoResolveOn != "" {
		p.within = in.WithinMinutes
	}
	h.wire = append(h.wire, svcWire{svcTypeBase + "exceptionpolicy.ExceptionPolicyDeclared", in.SourceType})
}

func (h *svcHarness) published(c *svcCase, event string) {
	h.wire = append(h.wire, svcWire{svcTypeBase + "exceptioncase." + event, c.id})
}

// wantErr fails unless err is want (errors.Is); a nil want means the call must succeed.
func wantErr(t *rapid.T, op string, err, want error) {
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("%s: %v, model refuses with %v", op, err, want)
	case want == nil && err != nil:
		t.Fatalf("%s: %v, the model accepts it", op, err)
	}
}

func (h *svcHarness) freshID(t *rapid.T, id string) {
	for _, c := range h.order {
		if c.id == id || id == "" {
			t.Fatalf("minted case id %q is not fresh", id)
		}
	}
}

// opened records a new case found under key in the store (its id is minted by the service: assert it is fresh).
func (h *svcHarness) opened(t *rapid.T, typ, subject, manualKey string) *svcCase {
	key, err := shared.NewDedupKey(typ, subject, "")
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	stored, err := h.cases.FindOpenByDedupKey(context.Background(), key)
	if err != nil {
		t.Fatalf("the opened case for %s/%s is not stored: %v", typ, subject, err)
	}
	h.freshID(t, stored.ID())
	sla := h.policy[typ].sla
	c := &svcCase{id: stored.ID(), typ: typ, subject: subject, manualKey: manualKey, status: exceptioncase.StatusOpen, occ: 1, sla: sla, openedAt: h.clock.t, lastSeen: h.clock.t}
	h.byKey[typ+"|"+subject] = c
	h.order = append(h.order, c)
	h.published(c, "ExceptionOpened")
	return c
}
