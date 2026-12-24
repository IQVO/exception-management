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

const (
	pbtSource   = "com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed"
	pbtOnType   = "com.warehouse.wes.order-management.order.OrderRepromised"
	pbtDeclared = "2026-11-14T08:00:00Z"
)

func pbtAt() time.Time {
	at, err := time.Parse(time.RFC3339, pbtDeclared)
	if err != nil {
		panic(err)
	}
	return at
}

func pbtInput(t *rapid.T) exceptionpolicy.DeclareInput {
	in := exceptionpolicy.DeclareInput{
		SourceType: pbtSource,
		Severity:   rapid.SampledFrom([]shared.Severity{shared.SeverityLow, shared.SeverityMedium, shared.SeverityHigh, shared.SeverityCritical}).Draw(t, "sev"),
		Queue:      rapid.SampledFrom([]string{"ps-main", "ps-2", "cps-front"}).Draw(t, "queue"),
		SLAMinutes: rapid.Int64Range(1, 10_000).Draw(t, "sla"),
		At:         pbtAt().Add(time.Duration(rapid.IntRange(0, 100000).Draw(t, "atMin")) * time.Minute),
	}
	if rapid.Bool().Draw(t, "withRule") {
		r, err := exceptionpolicy.NewRule(pbtOnType, rapid.Int64Range(1, 1000).Draw(t, "within"))
		if err != nil {
			t.Fatalf("NewRule: %v", err)
		}
		in.AutoResolve = &r
	}
	return in
}

// TestPolicyVersionsProp: Declare starts at version 1; every Redeclare returns a NEW policy with version + 1 and the
// new fields, and leaves the receiver (the history) untouched; every version survives Snapshot/Restore unchanged.
func TestPolicyVersionsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p, err := exceptionpolicy.Declare(pbtInput(t))
		if err != nil || p.Version() != 1 {
			t.Fatalf("Declare: %v, version %v", err, p)
		}
		for range rapid.IntRange(1, 6).Draw(t, "redeclares") {
			before := p.Snapshot()
			in := pbtInput(t)
			next, err := p.Redeclare(in)
			if err != nil {
				t.Fatalf("Redeclare: %v", err)
			}
			if next == p || next.Version() != before.Version+1 || next.Severity() != in.Severity || next.Queue() != in.Queue ||
				next.SLAMinutes() != in.SLAMinutes || next.SourceType() != before.SourceType {
				t.Fatalf("Redeclare = %+v from %+v with %+v", next.Snapshot(), before, in)
			}
			if !reflect.DeepEqual(p.Snapshot(), before) {
				t.Fatalf("Redeclare mutated the receiver: %+v -> %+v", before, p.Snapshot())
			}
			back, err := exceptionpolicy.Restore(next.Snapshot())
			if err != nil || !reflect.DeepEqual(back.Snapshot(), next.Snapshot()) {
				t.Fatalf("Restore(Snapshot) = %+v, %v", back, err)
			}
			p = next
		}
	})
}

// TestPolicyRuleIsDefensivelyCopiedProp: mutating the rule a caller passed in, or the one AutoResolve returns, never
// changes the policy.
func TestPolicyRuleIsDefensivelyCopiedProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := pbtInput(t)
		if in.AutoResolve == nil {
			return
		}
		want := in.AutoResolve.WithinMinutes()
		p, err := exceptionpolicy.Declare(in)
		if err != nil {
			t.Fatalf("Declare: %v", err)
		}
		*in.AutoResolve = exceptionpolicy.Rule{}
		*p.AutoResolve() = exceptionpolicy.Rule{}
		if got := p.AutoResolve(); got == nil || got.WithinMinutes() != want || got.OnType() != pbtOnType {
			t.Fatalf("the policy's rule changed through a caller's pointer: %+v", got)
		}
	})
}

// TestDeclareValidationProp: a single broken field is refused with that field's error, a refused Redeclare yields no
// policy, and a Redeclare for another source type is refused.
func TestDeclareValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		good := pbtInput(t)
		p, err := exceptionpolicy.Declare(good)
		if err != nil {
			t.Fatalf("Declare: %v", err)
		}
		breakers := []struct {
			mutate func(*exceptionpolicy.DeclareInput)
			want   error
		}{
			{func(i *exceptionpolicy.DeclareInput) { i.SourceType = "TaskCPTMissed" }, exceptionpolicy.ErrInvalidSourceType},
			{func(i *exceptionpolicy.DeclareInput) { i.SourceType = "com.warehouse.a.b.lower" }, exceptionpolicy.ErrInvalidSourceType},
			{func(i *exceptionpolicy.DeclareInput) { i.Severity = "NOPE" }, exceptionpolicy.ErrInvalidSeverity},
			{func(i *exceptionpolicy.DeclareInput) { i.Queue = " \t" }, exceptionpolicy.ErrBlankQueue},
			{func(i *exceptionpolicy.DeclareInput) { i.SLAMinutes = rapid.Int64Range(-3, 0).Draw(t, "badSLA") }, exceptionpolicy.ErrInvalidSLA},
			{func(i *exceptionpolicy.DeclareInput) { i.At = time.Time{} }, exceptionpolicy.ErrNoTimestamp},
		}
		b := rapid.SampledFrom(breakers).Draw(t, "break")
		bad := good
		b.mutate(&bad)
		if got, err := exceptionpolicy.Declare(bad); !errors.Is(err, b.want) || got != nil {
			t.Fatalf("Declare(%+v) = %v, %v, want %v", bad, got, err, b.want)
		}
		before := p.Snapshot()
		if got, err := p.Redeclare(bad); err == nil || got != nil || !reflect.DeepEqual(p.Snapshot(), before) {
			t.Fatalf("Redeclare(%+v) = %v, %v", bad, got, err)
		}
		other := good
		other.SourceType = "com.warehouse.wes.other.ctx.Thing"
		if _, err := p.Redeclare(other); !errors.Is(err, exceptionpolicy.ErrInvalidSourceType) {
			t.Fatalf("Redeclare for another source type: %v", err)
		}
	})
}

// TestSLADueProp: SLADue is openedAt + sla_minutes, in UTC, for any open time.
func TestSLADueProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := pbtInput(t)
		p, err := exceptionpolicy.Declare(in)
		if err != nil {
			t.Fatalf("Declare: %v", err)
		}
		opened := time.Unix(rapid.Int64Range(0, 4_000_000_000).Draw(t, "unix"), 0)
		got := p.SLADue(opened)
		if !got.Equal(opened.Add(time.Duration(in.SLAMinutes)*time.Minute)) || got.Location() != time.UTC {
			t.Fatalf("SLADue(%v) = %v for %d minutes", opened, got, in.SLAMinutes)
		}
	})
}

// TestRuleMatchesProp: the auto-resolve matcher is exactly "same type AND the case's work-unit reference reverses to
// the correlated order id AND now <= lastOccurrence + within": the window boundary is inclusive and one nanosecond
// later is out; anything else is a fail-soft false, never a panic.
func TestRuleMatchesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		within := rapid.Int64Range(1, 5000).Draw(t, "within")
		rule, err := exceptionpolicy.NewRule(pbtOnType, within)
		if err != nil {
			t.Fatalf("NewRule: %v", err)
		}
		order := rapid.StringOfN(rapid.SampledFrom([]rune("ORD-0123")), 1, 10, -1).Draw(t, "order")
		last := pbtAt().Add(time.Duration(rapid.Int64Range(0, 1_000_000).Draw(t, "lastMin")) * time.Minute)
		deadline := last.Add(time.Duration(within) * time.Minute)
		m := exceptionpolicy.Match{
			CorrelatedType: pbtOnType, CorrelatedOrderID: order,
			CaseSourceRef: shared.FormatWorkUnitRef(order, rapid.IntRange(1, 99).Draw(t, "line")), LastOccurrenceAt: last, Now: deadline,
		}
		if !rule.Matches(m) {
			t.Fatalf("no match exactly at the deadline: %+v", m)
		}
		late := m
		late.Now = deadline.Add(time.Nanosecond)
		if rule.Matches(late) {
			t.Fatalf("match one nanosecond past the deadline: %+v", late)
		}
		for name, wrong := range map[string]func(*exceptionpolicy.Match){
			"type":  func(x *exceptionpolicy.Match) { x.CorrelatedType = pbtSource },
			"order": func(x *exceptionpolicy.Match) { x.CorrelatedOrderID = order + "x" },
			"ref":   func(x *exceptionpolicy.Match) { x.CaseSourceRef = order },
		} {
			x := m
			wrong(&x)
			if rule.Matches(x) {
				t.Fatalf("matched despite a wrong %s: %+v", name, x)
			}
		}
		if rule.ID(pbtSource) != pbtSource+"->"+pbtOnType {
			t.Fatalf("rule id %q", rule.ID(pbtSource))
		}
	})
}

// TestNewRuleProp: a rule needs a full CloudEvents type and a window of at least one minute; whatever it accepts it
// reports back unchanged.
func TestNewRuleProp(t *testing.T) {
	types := []struct {
		v  string
		ok bool
	}{
		{pbtOnType, true}, {"com.warehouse.a.b.C", true}, {"com.warehouse.a.C", false}, {"com.warehouse.a.b.c", false},
		{"com.warehouse.a.b.", false}, {"x.warehouse.a.b.C", false}, {"", false},
	}
	rapid.Check(t, func(t *rapid.T) {
		typ := rapid.SampledFrom(types).Draw(t, "type")
		within := rapid.Int64Range(-3, 100).Draw(t, "within")
		r, err := exceptionpolicy.NewRule(typ.v, within)
		if typ.ok && within >= 1 {
			if err != nil || r.OnType() != typ.v || r.WithinMinutes() != within {
				t.Fatalf("NewRule(%q, %d) = %+v, %v", typ.v, within, r, err)
			}
		} else if err == nil {
			t.Fatalf("NewRule(%q, %d) accepted", typ.v, within)
		}
	})
}
