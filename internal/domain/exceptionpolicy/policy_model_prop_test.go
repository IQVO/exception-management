package exceptionpolicy_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/exception-management/internal/domain/exceptionpolicy"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// The policy model test (STANDARD section 2). A policy is an append-only chain of versions: Declare creates
// version 1, Redeclare returns the next version as a NEW value and never touches the receiver (ADR 0002). The model
// is the list of versions the chain must hold, written from those rules; every version ever produced is kept and
// re-checked at every step, so a Redeclare that rewrites history fails at once.

var pmZone = time.FixedZone("BRT", -3*60*60)

// pmType is a source type draw with the validity the rule "a full CloudEvents type: com.warehouse.<a>.<b>.<Event>,
// the last segment PascalCase" gives it.
type pmType struct {
	v  string
	ok bool
}

var pmBadTypes = []pmType{
	{"TaskCPTMissed", false}, {"com.warehouse.a.b.lower", false}, {"com.warehouse.a.B", false},
	{"com.warehouse.a.b.", false}, {"", false}, {"xcom.warehouse.a.b.C", false}, {"com.warehouse.a.b.@", false},
}

// pmRule is the rule the model expects (nil = no rule).
type pmRule struct {
	onType string
	within int64
}

// pmVersion is one version the chain must hold.
type pmVersion struct {
	sourceType string
	version    int64
	severity   shared.Severity
	queue      string
	sla        int64
	rule       *pmRule
	declaredAt time.Time
}

// pmDraw is one drawn declaration: the input and the error the documented rules predict for it (in the order the
// rules are listed: source type, severity, queue, SLA, timestamp).
type pmDraw struct {
	in   exceptionpolicy.DeclareInput
	rule *pmRule
	want error
}

func pmDrawInput(t *rapid.T, sourceType string) pmDraw {
	d := pmDraw{in: exceptionpolicy.DeclareInput{
		SourceType: sourceType,
		Severity:   rapid.SampledFrom([]shared.Severity{shared.SeverityLow, shared.SeverityMedium, shared.SeverityHigh, shared.SeverityCritical}).Draw(t, "sev"),
		Queue:      rapid.SampledFrom([]string{"ps-main", "ps-2", "q\x00"}).Draw(t, "queue"),
		SLAMinutes: rapid.SampledFrom([]int64{1, 2, 30, 10_000}).Draw(t, "sla"),
		At:         time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC).Add(time.Duration(rapid.IntRange(0, 100000).Draw(t, "atMin")) * time.Minute),
	}}
	if rapid.Bool().Draw(t, "atInBRT") {
		d.in.At = d.in.At.In(pmZone)
	}
	if rapid.Bool().Draw(t, "withRule") {
		within := rapid.SampledFrom([]int64{1, 2, 60, 1000}).Draw(t, "within")
		on := rapid.SampledFrom([]string{pbtOnType, "com.warehouse.a.b.C"}).Draw(t, "onType")
		r, err := exceptionpolicy.NewRule(on, within)
		if err != nil {
			t.Fatalf("NewRule(%q, %d): %v", on, within, err)
		}
		d.in.AutoResolve, d.rule = &r, &pmRule{onType: on, within: within}
	}
	pmInjectFaults(t, &d)
	return d
}

// pmInjectFaults breaks each field independently one time in six; the first broken field in rule order names the
// predicted error.
func pmInjectFaults(t *rapid.T, d *pmDraw) {
	var faults []error
	if rapid.IntRange(0, 5).Draw(t, "badType") == 0 {
		d.in.SourceType = rapid.SampledFrom(pmBadTypes).Draw(t, "type").v
		faults = append(faults, exceptionpolicy.ErrInvalidSourceType)
	}
	if rapid.IntRange(0, 5).Draw(t, "badSev") == 0 {
		d.in.Severity = rapid.SampledFrom([]shared.Severity{"", "low", "URGENT"}).Draw(t, "sevBad")
		faults = append(faults, exceptionpolicy.ErrInvalidSeverity)
	}
	if rapid.IntRange(0, 5).Draw(t, "badQueue") == 0 {
		d.in.Queue = rapid.SampledFrom([]string{"", " ", "\u00a0\ufeff"}).Draw(t, "queueBad")
		faults = append(faults, exceptionpolicy.ErrBlankQueue)
	}
	if rapid.IntRange(0, 5).Draw(t, "badSLA") == 0 {
		d.in.SLAMinutes = rapid.SampledFrom([]int64{0, -1, -10_000}).Draw(t, "slaBad")
		faults = append(faults, exceptionpolicy.ErrInvalidSLA)
	}
	if rapid.IntRange(0, 5).Draw(t, "badAt") == 0 {
		d.in.At = time.Time{}
		faults = append(faults, exceptionpolicy.ErrNoTimestamp)
	}
	if len(faults) > 0 {
		d.want = faults[0]
	}
}

// version is the model's expectation for an accepted draw at version v.
func (d pmDraw) version(sourceType string, v int64) pmVersion {
	return pmVersion{
		sourceType: sourceType, version: v, severity: d.in.Severity, queue: d.in.Queue, sla: d.in.SLAMinutes,
		rule: d.rule, declaredAt: d.in.At.UTC(),
	}
}

func pmViewOf(p *exceptionpolicy.Policy) pmVersion {
	v := pmVersion{
		sourceType: p.SourceType(), version: p.Version(), severity: p.Severity(), queue: p.Queue(), sla: p.SLAMinutes(),
		declaredAt: p.DeclaredAt(),
	}
	if r := p.AutoResolve(); r != nil {
		v.rule = &pmRule{onType: r.OnType(), within: r.WithinMinutes()}
	}
	return v
}

// policyHarness keeps every version produced (the chain) next to the model's list.
type policyHarness struct {
	chain []*exceptionpolicy.Policy
	model []pmVersion
	cov   *modelCoverage
}

func (h *policyHarness) current() *exceptionpolicy.Policy { return h.chain[len(h.chain)-1] }

func (h *policyHarness) outcome(t *rapid.T, name string, got *exceptionpolicy.Policy, err, want error) bool {
	switch {
	case want != nil && (!errors.Is(err, want) || got != nil):
		t.Fatalf("%s: got (%v, %v), model refuses with %v and no policy", name, got, err, want)
	case want == nil && (err != nil || got == nil):
		t.Fatalf("%s: (%v, %v), the model accepts it", name, got, err)
	case want != nil:
		h.cov.mark("refused:" + name)
		return false
	}
	h.cov.mark("ok:" + name)
	return true
}

// declare runs the factory: version 1 with exactly the input's fields, for any valid source type.
func (h *policyHarness) declare(t *rapid.T) {
	d := pmDrawInput(t, rapid.SampledFrom([]string{pbtSource, "com.warehouse.wes.other.ctx.Thing"}).Draw(t, "declType"))
	got, err := exceptionpolicy.Declare(d.in)
	if h.outcome(t, "declare", got, err, d.want) {
		if v := pmViewOf(got); !reflect.DeepEqual(v, d.version(d.in.SourceType, 1)) {
			t.Fatalf("Declare = %+v, model %+v", v, d.version(d.in.SourceType, 1))
		}
	}
}

// redeclare runs the next version on the current one, as the use case does; a draw for another (valid) source type
// is refused before any other rule.
func (h *policyHarness) redeclare(t *rapid.T) {
	sourceType := pbtSource
	other := rapid.IntRange(0, 7).Draw(t, "otherType") == 0
	if other {
		sourceType = "com.warehouse.wes.other.ctx.Thing"
	}
	d := pmDrawInput(t, sourceType)
	if d.in.SourceType != pbtSource {
		d.want = exceptionpolicy.ErrInvalidSourceType
	}
	cur := h.current()
	got, err := cur.Redeclare(d.in)
	if !h.outcome(t, "redeclare", got, err, d.want) {
		return
	}
	want := d.version(pbtSource, h.model[len(h.model)-1].version+1)
	if got == cur || !reflect.DeepEqual(pmViewOf(got), want) {
		t.Fatalf("Redeclare = %+v (same pointer %v), model %+v", pmViewOf(got), got == cur, want)
	}
	h.chain, h.model = append(h.chain, got), append(h.model, want)
}

// redeclareOld redeclares an OLDER version: the domain still answers that version + 1 as a new value (the store's
// primary key is what refuses the duplicate) and leaves the chain untouched.
func (h *policyHarness) redeclareOld(t *rapid.T) {
	if len(h.chain) < 2 {
		return
	}
	i := rapid.IntRange(0, len(h.chain)-2).Draw(t, "old")
	d := pmDrawInput(t, pbtSource)
	got, err := h.chain[i].Redeclare(d.in)
	if h.outcome(t, "redeclareOld", got, err, d.want) {
		if want := d.version(pbtSource, h.model[i].version+1); !reflect.DeepEqual(pmViewOf(got), want) {
			t.Fatalf("Redeclare of v%d = %+v, model %+v", h.model[i].version, pmViewOf(got), want)
		}
	}
}

// observe reads the derived values of a random version: SLADue and the declaration fact.
func (h *policyHarness) observe(t *rapid.T) {
	i := rapid.IntRange(0, len(h.chain)-1).Draw(t, "observed")
	p, m := h.chain[i], h.model[i]
	opened := time.Unix(rapid.Int64Range(0, 4_000_000_000).Draw(t, "openedUnix"), 0).In(pmZone)
	due := p.SLADue(opened)
	if !due.Equal(opened.Add(time.Duration(m.sla)*time.Minute)) || due.Location() != time.UTC {
		t.Fatalf("v%d SLADue(%v) = %v for %d minutes", m.version, opened, due, m.sla)
	}
	d := p.Declaration()
	if d.EventName() != "ExceptionPolicyDeclared" || d.SourceType() != m.sourceType || d.Version() != m.version || !d.OccurredAt().Equal(m.declaredAt) {
		t.Fatalf("v%d declaration %s/%s/v%d/%v, model %+v", m.version, d.EventName(), d.SourceType(), d.Version(), d.OccurredAt(), m)
	}
}

// check is the invariant: every version ever produced still equals the model (append-only history), versions are
// 1..n with no gap, and each one survives Restore(Snapshot()) unchanged.
func (h *policyHarness) check(t *rapid.T) {
	for i, p := range h.chain {
		if got := pmViewOf(p); !reflect.DeepEqual(got, h.model[i]) || got.version != int64(i+1) {
			t.Fatalf("version %d changed or out of order: %+v, model %+v", i+1, got, h.model[i])
		}
		snap := p.Snapshot()
		back, err := exceptionpolicy.Restore(snap)
		if err != nil || !reflect.DeepEqual(pmViewOf(back), h.model[i]) || !reflect.DeepEqual(back.Snapshot(), snap) {
			t.Fatalf("Restore(Snapshot()) of v%d = %v, %v", i+1, back, err)
		}
	}
}

func (h *policyHarness) state() string {
	s := "V1"
	if len(h.chain) > 1 {
		s = "VN"
	}
	if h.model[len(h.model)-1].rule != nil {
		return s + "+rule"
	}
	return s
}

func runPolicyModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		d := pmDrawInput(t, pbtSource)
		d.want = nil
		d.in.SourceType, d.in.Queue, d.in.SLAMinutes = pbtSource, "ps-main", 30
		if d.in.Severity == "" || d.in.At.IsZero() {
			d.in.Severity, d.in.At = shared.SeverityHigh, time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC)
		}
		if !d.in.Severity.Valid() {
			d.in.Severity = shared.SeverityLow
		}
		p, err := exceptionpolicy.Declare(d.in)
		if err != nil {
			t.Fatalf("Declare: %v", err)
		}
		h := &policyHarness{chain: []*exceptionpolicy.Policy{p}, model: []pmVersion{d.version(pbtSource, 1)}, cov: cov}
		h.check(t)
		cov.repeat(t, map[string]func(*rapid.T){
			"declare":      h.declare,
			"redeclare":    h.redeclare,
			"redeclareOld": h.redeclareOld,
			"observe":      h.observe,
		}, h.check, h.state)
	})
}

// TestPolicyChainModelProp drives a policy chain through Declare, Redeclare (on the current and on an older
// version, valid and broken inputs, another source type) and observations, and checks each against the model: a
// refusal names the first broken rule and yields no policy, an acceptance is exactly the next version with the
// input's fields (declaredAt in UTC), history never changes, and every version survives Snapshot/Restore.
func TestPolicyChainModelProp(t *testing.T) { runPolicyModel(t, nil) }

// TestPolicyChainModelPropCoverage: at rapid's default 100 checks the generators reach a multi-version chain with
// and without a rule, and every command both accepted and refused.
func TestPolicyChainModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runPolicyModel(t, cov)
	cov.require(t, "V1", "V1+rule", "VN", "VN+rule",
		"ok:declare", "refused:declare", "ok:redeclare", "refused:redeclare", "ok:redeclareOld", "refused:redeclareOld")
}

// TestZeroRuleIsAcceptedButNotRestorableObservationO6 pins today's behaviour recorded as PBT.md O-6: Declare does
// not re-validate the rule it is handed, so the zero Rule value (only reachable by a caller that skips NewRule; the
// use case never does) is accepted and then refused by Restore. If the owner decides Declare must refuse it, this
// test changes with that decision.
func TestZeroRuleIsAcceptedButNotRestorableObservationO6(t *testing.T) {
	zero := exceptionpolicy.Rule{}
	p, err := exceptionpolicy.Declare(exceptionpolicy.DeclareInput{
		SourceType: pbtSource, Severity: shared.SeverityHigh, Queue: "ps-main", SLAMinutes: 30, AutoResolve: &zero,
		At: time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("Declare with the zero rule: %v (O-6 resolved? update PBT.md)", err)
	}
	if _, err := exceptionpolicy.Restore(p.Snapshot()); !errors.Is(err, exceptionpolicy.ErrInvalidSourceType) {
		t.Fatalf("Restore of the zero rule: %v, want ErrInvalidSourceType (O-6)", err)
	}
}
