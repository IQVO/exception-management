//go:build integration

package postgres_test

// Real-Postgres tests of the source-escalation path (ADR 0019) and the
// position-block closer (ADR 0020): an OVERDUE fact saves its open or touch
// and its escalation as two guarded versions in ONE transaction, the outbox
// carries exactly one ExceptionEscalated, a redelivered id is a duplicate,
// the level-triggered re-fires never open a case storm, and an Unblocked
// with no case opens nothing. The memory repo's guard is not the SQL one,
// so these run against the real schema.

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptionpolicy"
	"github.com/claudioed/exception-management/internal/domain/shared"
	"github.com/claudioed/exception-management/internal/testing/pgtest"
	"github.com/jackc/pgx/v5/pgxpool"
)

const ackRiskType = "com.warehouse.wes.network-fulfillment.networkorder.AcknowledgementDeadlineAtRisk"

type flowClock struct{ t *time.Time }

func (c flowClock) Now() time.Time { return *c.t }

type flowRig struct {
	pool    *pgxpool.Pool
	consume *usecases.ConsumeFact
	closer  *usecases.AutoResolveOnClosingFact
	repo    *postgres.CaseRepo
	now     *time.Time
}

func newFlowRig(t *testing.T) *flowRig {
	t.Helper()
	pool := pgtest.NewPool(t)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	clk := flowClock{&now}
	repo := postgres.NewCaseRepo(pool)
	pols := postgres.NewPolicyRepo(pool)
	pub := postgres.NewOutboxPublisher(pool)
	uow := postgres.NewUnitOfWork(pool)
	proc := postgres.NewProcessedEventRepo(pool)
	p, err := exceptionpolicy.Declare(exceptionpolicy.DeclareInput{SourceType: ackRiskType, Severity: shared.SeverityHigh, Queue: "network", SLAMinutes: 600, At: now})
	if err != nil {
		t.Fatal(err)
	}
	if err := pols.Save(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	ot := &usecases.OpenOrTouchException{Cases: repo, Policies: pols, Events: pub, IDs: memory.NewIDGen(), Clock: clk, UnitOfWork: uow}
	return &flowRig{
		pool: pool, repo: repo, now: &now,
		consume: &usecases.ConsumeFact{Processed: proc, OpenOrTouch: ot, UnitOfWork: uow},
		closer:  &usecases.AutoResolveOnClosingFact{Processed: proc, Cases: repo, Events: pub, Clock: clk, UnitOfWork: uow},
	}
}

func (r *flowRig) fact(id string, deadline *time.Time, typ, subject, site string) usecases.Fact {
	f := usecases.Fact{SourceType: typ, SourceSubject: subject, SiteID: site, SourceEventID: id, Payload: []byte(`{"k":"` + id + `"}`)}
	if deadline != nil {
		f.Escalation = &usecases.SourceEscalation{Deadline: *deadline}
	}
	return f
}

func (r *flowRig) q(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := r.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (r *flowRig) outbox(t *testing.T, event string) int {
	return r.q(t, `SELECT count(*) FROM outbox WHERE payload::text LIKE '%'||$1||'%'`, event)
}

func (r *flowRig) cases(t *testing.T, subject string) int {
	return r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject=$1`, subject)
}

func (r *flowRig) exec(t *testing.T, f usecases.Fact) usecases.Outcome {
	t.Helper()
	o, err := r.consume.Execute(context.Background(), f)
	if err != nil {
		t.Fatalf("consume %s: %v", f.SourceEventID, err)
	}
	return o
}

func (r *flowRig) resolveLatest(t *testing.T, subject, site string, at time.Time) {
	t.Helper()
	c, err := r.repo.FindOpenByDedupKey(context.Background(), shared.DedupKey{SourceType: ackRiskType, SourceSubject: subject, SiteID: site})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Resolve("WORK_COMPLETED", "OPERATOR_UNAVAILABLE", "", shared.Actor{Kind: shared.ActorOperator, Name: "op"}, at); err != nil {
		t.Fatal(err)
	}
	if err := r.repo.Save(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}

// OVERDUE with no case -> INSERT then UPDATE in one tx; v2; one Escalated.
// Same id redelivered -> duplicate; new id -> touch only.
func TestOverdueWithNoCaseOpensEscalatedInOneTransaction(t *testing.T) {
	r := newFlowRig(t)
	dl := r.now.Add(-time.Hour)
	r.exec(t, r.fact("ev-1", &dl, ackRiskType, "po-1", "s1"))
	if v := r.q(t, `SELECT version FROM exception_cases WHERE source_subject='po-1'`); v != 2 {
		t.Fatalf("version=%d want 2", v)
	}
	if r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='po-1' AND escalated`) != 1 {
		t.Fatal("not escalated in DB")
	}
	if o := r.exec(t, r.fact("ev-1", &dl, ackRiskType, "po-1", "s1")); o != usecases.OutcomeDuplicate {
		t.Fatalf("redelivery outcome %s", o)
	}
	r.exec(t, r.fact("ev-2", &dl, ackRiskType, "po-1", "s1"))
	if n := r.outbox(t, "ExceptionEscalated"); n != 1 {
		t.Fatalf("Escalated rows=%d want 1", n)
	}
	if n := r.outbox(t, "ExceptionOpened"); n != 1 {
		t.Fatalf("Opened rows=%d", n)
	}
	if v := r.q(t, `SELECT version FROM exception_cases WHERE source_subject='po-1'`); v != 3 {
		t.Fatalf("version=%d want 3", v)
	}
	if o := r.q(t, `SELECT occurrence FROM exception_cases WHERE source_subject='po-1'`); o != 2 {
		t.Fatalf("occurrence=%d", o)
	}
}

// APPROACHING opens; OVERDUE -> UPDATE, UPDATE in one tx (v1 -> v3).
func TestOverdueOnAnOpenCaseSavesTouchAndEscalationTogether(t *testing.T) {
	r := newFlowRig(t)
	dl := r.now.Add(time.Hour)
	r.exec(t, r.fact("a-1", nil, ackRiskType, "po-2", "s1"))
	*r.now = r.now.Add(2 * time.Hour)
	r.exec(t, r.fact("o-1", &dl, ackRiskType, "po-2", "s1"))
	if v := r.q(t, `SELECT version FROM exception_cases WHERE source_subject='po-2'`); v != 3 {
		t.Fatalf("version=%d want 3", v)
	}
	if n := r.outbox(t, "ExceptionEscalated"); n != 1 {
		t.Fatalf("Escalated=%d", n)
	}
	r.exec(t, r.fact("a-2", nil, ackRiskType, "po-2", "s1")) // APPROACHING never de-escalates
	if r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='po-2' AND escalated`) != 1 {
		t.Fatal("de-escalated")
	}
}

// Resolved before deadline -> one new case; every later
// sweep re-fire touches; resolved after deadline -> touches; exact instant -> touch.
func TestOverdueRefiresNeverOpenACaseStorm(t *testing.T) {
	r := newFlowRig(t)
	dl := r.now.Add(30 * time.Minute)
	r.exec(t, r.fact("a-1", nil, ackRiskType, "po-3", "s1"))
	r.resolveLatest(t, "po-3", "s1", r.now.Add(10*time.Minute)) // before deadline
	*r.now = dl.Add(time.Minute)
	for i := 0; i < 5; i++ {
		r.exec(t, r.fact("o-"+string(rune('a'+i)), &dl, ackRiskType, "po-3", "s1"))
		*r.now = r.now.Add(time.Minute)
	}
	if n := r.cases(t, "po-3"); n != 2 {
		t.Fatalf("cases=%d want 2", n)
	}
	if n := r.outbox(t, "ExceptionEscalated"); n != 1 {
		t.Fatalf("Escalated=%d want 1", n)
	}
	r.resolveLatest(t, "po-3", "s1", *r.now) // after deadline
	for i := 0; i < 3; i++ {
		*r.now = r.now.Add(time.Minute)
		r.exec(t, r.fact("p-"+string(rune('a'+i)), &dl, ackRiskType, "po-3", "s1"))
	}
	if n := r.cases(t, "po-3"); n != 2 {
		t.Fatalf("after late resolve cases=%d want 2", n)
	}
	// exact instant
	dl2 := r.now.Add(time.Hour).Truncate(time.Second)
	r.exec(t, r.fact("x-1", nil, ackRiskType, "po-4", "s1"))
	r.resolveLatest(t, "po-4", "s1", dl2)
	*r.now = dl2.Add(time.Minute)
	r.exec(t, r.fact("x-2", &dl2, ackRiskType, "po-4", "s1"))
	if n := r.cases(t, "po-4"); n != 1 {
		t.Fatalf("exact instant cases=%d want 1", n)
	}
	// 1 microsecond before (PG precision) -> new case
	dl3 := r.now.Add(time.Hour).Truncate(time.Second)
	r.exec(t, r.fact("y-1", nil, ackRiskType, "po-5", "s1"))
	r.resolveLatest(t, "po-5", "s1", dl3.Add(-time.Microsecond))
	*r.now = dl3.Add(time.Minute)
	r.exec(t, r.fact("y-2", &dl3, ackRiskType, "po-5", "s1"))
	if n := r.cases(t, "po-5"); n != 2 {
		t.Fatalf("1us-before cases=%d want 2", n)
	}
	// A resend of the superseding event id is a duplicate (processed_events).
	if o := r.exec(t, r.fact("y-2", &dl3, ackRiskType, "po-5", "s1")); o != usecases.OutcomeDuplicate {
		t.Fatalf("resend outcome %s", o)
	}
}

const positionBlockedType = "com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked"
const positionUnblockedType = "com.warehouse.wes.asrs-control.positionblock.StoragePositionUnblocked"

// The asrs-control position block on Postgres with the migration-seeded policy.
func TestPositionBlockLifecycle(t *testing.T) {
	r := newFlowRig(t)
	ctx := context.Background()
	closeF := func(id, blk string) usecases.Outcome {
		o, err := r.closer.Execute(ctx, usecases.ClosingFact{EventID: id, CaseSourceType: positionBlockedType, Subject: blk, ClosingType: positionUnblockedType, Note: "position unblocked"})
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	if o := closeF("u-0", "blk-0"); o != usecases.OutcomeNoMatch || r.cases(t, "blk-0") != 0 {
		t.Fatalf("unblock first: %s cases=%d", o, r.cases(t, "blk-0"))
	}
	r.exec(t, r.fact("b-0", nil, positionBlockedType, "blk-0", ""))
	if r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='blk-0' AND status<>'RESOLVED'`) != 1 {
		t.Fatal("blocked after early unblock did not open")
	}
	r.exec(t, r.fact("b-1", nil, positionBlockedType, "blk-1", ""))
	if o := closeF("u-1", "blk-1"); o != usecases.OutcomeApplied {
		t.Fatalf("unblock: %s", o)
	}
	if o := closeF("u-1", "blk-1"); o != usecases.OutcomeDuplicate {
		t.Fatalf("unblock redelivery: %s", o)
	}
	if o := closeF("u-1b", "blk-1"); o != usecases.OutcomeDuplicate {
		t.Fatalf("second unblock: %s", o)
	}
	if r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='blk-1' AND status='RESOLVED' AND auto_resolved AND version=2`) != 1 {
		t.Fatal("not auto-resolved at v2")
	}
	if n := r.outbox(t, "ExceptionAutoResolved"); n != 1 {
		t.Fatalf("AutoResolved rows=%d", n)
	}
	r.exec(t, r.fact("b-2", nil, positionBlockedType, "blk-2", "")) // re-block: new id
	if r.cases(t, "blk-2") != 1 {
		t.Fatal("re-block no case")
	}
}

// A separate-decision fact (ADR 0018) records its payload on the touch,
// and after the case is resolved opens a new case: the upsert writes the
// refreshed source_payload, and the partial unique index accepts the new
// open case beside the resolved one.
func TestSeparateDecisionRefreshesThePayloadAndSupersedesTheResolvedCase(t *testing.T) {
	r := newFlowRig(t)
	decision := func(id, payload string) usecases.Fact {
		f := r.fact(id, nil, ackRiskType, "R-1/2", "")
		f.Payload = []byte(payload)
		f.SupersedeResolved, f.RefreshPayload = true, true
		return f
	}
	r.exec(t, decision("s-1", `{"shortfall_quantity":3}`))
	r.exec(t, decision("s-2", `{"shortfall_quantity":7}`))
	if n := r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='R-1/2' AND occurrence=2 AND source_payload->>'shortfall_quantity'='7'`); n != 1 {
		t.Fatalf("touched case with the latest payload = %d, want 1", n)
	}
	c, err := r.repo.FindOpenByDedupKey(context.Background(), shared.DedupKey{SourceType: ackRiskType, SourceSubject: "R-1/2"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Resolve("WORK_COMPLETED", "OPERATOR_UNAVAILABLE", "", shared.Actor{Kind: shared.ActorOperator, Name: "op"}, *r.now); err != nil {
		t.Fatal(err)
	}
	if err := r.repo.Save(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	r.exec(t, decision("s-3", `{"shortfall_quantity":4}`))
	if n := r.cases(t, "R-1/2"); n != 2 {
		t.Fatalf("cases = %d, want the resolved one and a new one", n)
	}
	if n := r.q(t, `SELECT count(*) FROM exception_cases WHERE source_subject='R-1/2' AND status<>'RESOLVED' AND source_payload->>'shortfall_quantity'='4'`); n != 1 {
		t.Fatalf("new open case = %d, want 1", n)
	}
}
