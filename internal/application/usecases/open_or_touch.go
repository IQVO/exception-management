package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/exception-management/internal/application/ports"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// ErrPolicyUndeclared is returned when a consumed source type has no declared
// policy. The consumer logs it (WARN) and commits past — an undeclared source
// is a configuration gap, never a partition blocker (fleet consumer rule).
var ErrPolicyUndeclared = errors.New("usecases: no policy declared for the source type")

// Fact is one consumed source fact: the CloudEvents envelope fields the case
// freezes at open (ADR 0003).
type Fact struct {
	SourceType    string
	SourceSubject string
	SiteID        string
	SourceEventID string
	Payload       []byte
	// PolicyType, when set, is the source type whose policy governs the
	// case (carton-discrepancy routing: one source type, several policies).
	// Empty = SourceType.
	PolicyType string
	// Escalation, when set, says the source reports the anomaly worse
	// than at open (ADR 0019); nil = a plain occurrence.
	Escalation *SourceEscalation
	// SupersedeResolved marks a source whose every emission is its own
	// decision (ADR 0018): when the key's latest case is RESOLVED the fact
	// opens a new case instead of touching the resolved one.
	SupersedeResolved bool
	// RefreshPayload makes a touch of an open case record this fact's
	// payload (the latest source fact) instead of keeping the first.
	RefreshPayload bool
}

// SourceEscalation marks a fact whose producer reports its anomaly as
// escalated: the case it opens or touches gets the ESCALATED flag. Deadline
// is the instant the source missed; a case RESOLVED before it was closed
// while the risk was only approaching, so the fact opens a new case
// instead of touching the resolved one (ADR 0019).
type SourceEscalation struct {
	Deadline time.Time
}

// OpenOrTouchException is the consumer-driven entry point: the dedup decision
// of ADR 0002. A fact whose key has no case OPENS one (severity, queue and SLA
// from the current policy version); a fact whose key has a case TOUCHES it
// (occurrence+1, lastSeenAt), whatever its status — a resolved case stays
// resolved. A replay of the OPENING event id is a no-op returning the case.
type OpenOrTouchException struct {
	Cases      ports.ExceptionCaseRepo
	Policies   ports.ExceptionPolicyRepo
	Events     ports.EventPublisher
	IDs        ports.IDGen
	Clock      ports.Clock
	UnitOfWork ports.UnitOfWork // nil = unwrapped
	// Metrics records the business outcome of each fact (the Tier 2 counter,
	// ADR 0014); nil records nothing.
	Metrics ports.CaseMetrics
}

// Execute applies the fact and returns the case it opened or touched. Every
// call is counted once through Metrics: the decision, or the reason the fact
// was refused.
func (uc *OpenOrTouchException) Execute(ctx context.Context, fact Fact) (*exceptioncase.Case, error) {
	c, outcome, err := uc.decide(ctx, fact)
	uc.record(ctx, c, outcome, err)
	return c, err
}

// decide is Execute without the metrics: it applies the fact and reports
// what it did.
func (uc *OpenOrTouchException) decide(ctx context.Context, fact Fact) (*exceptioncase.Case, openOutcome, error) {
	key, err := shared.NewDedupKey(fact.SourceType, fact.SourceSubject, fact.SiteID)
	if err != nil {
		return nil, 0, err
	}
	policy, err := uc.Policies.Get(ctx, fact.policyType())
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil, 0, fmt.Errorf("%w: %s", ErrPolicyUndeclared, fact.policyType())
		}
		return nil, 0, err
	}
	now := uc.Clock.Now()
	in := exceptioncase.OpenInput{
		CaseID:        uc.IDs.NewCaseID(),
		Key:           key,
		Severity:      policy.Severity(),
		Queue:         policy.Queue(),
		SLAMinutes:    policy.SLAMinutes(),
		SourceEventID: fact.SourceEventID,
		Payload:       fact.Payload,
		At:            now,
	}
	latest, err := uc.Cases.FindOpenByDedupKey(ctx, key)
	if err != nil && !errors.Is(err, ports.ErrNotFound) {
		return nil, 0, err
	}
	var c *exceptioncase.Case
	outcome := openedCase
	switch {
	case latest == nil:
		c, err = exceptioncase.Open(in)
	case latest.SourceEventID() == fact.SourceEventID:
		return latest, replayedCase, nil // replay of the opening event: idempotent no-op
	case fact.supersedes(latest):
		c, err = exceptioncase.Open(in) // a new case beside the early-resolved one
	default:
		outcome = touchedCase
		c, err = fact.touch(latest, in)
	}
	if err != nil {
		return nil, 0, err
	}
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if err := uc.Cases.Save(ctx, c); err != nil {
			return err
		}
		if err := uc.escalate(ctx, c, fact, now); err != nil {
			return err
		}
		return uc.Events.PublishCaseEvents(ctx, c.DomainEvents()...)
	})
	if err != nil {
		return nil, 0, err
	}
	return c, outcome, nil
}

// escalate applies an escalating fact (ADR 0019) as its own transition,
// saved in the same unit of work as the open or touch: each accepted
// transition bumps the version by exactly one, and the store's guard
// accepts one bump per save.
func (uc *OpenOrTouchException) escalate(ctx context.Context, c *exceptioncase.Case, fact Fact, now time.Time) error {
	if fact.Escalation == nil {
		return nil
	}
	escalated, err := c.EscalateOnSourceFact(now)
	if err != nil || !escalated {
		return err
	}
	return uc.Cases.Save(ctx, c)
}

// supersedes reports whether the fact opens a new case instead of touching
// latest; only ever when latest is RESOLVED (a resolved case never
// reopens). A separate-decision fact always does (ADR 0018). An escalating
// fact does only when latest was resolved strictly before the deadline the
// source then missed (ADR 0019): a case resolved at or after the deadline
// was closed knowing it was overdue, so the producer's level-triggered
// re-fire only touches it.
func (f Fact) supersedes(latest *exceptioncase.Case) bool {
	if latest.Status() != exceptioncase.StatusResolved {
		return false
	}
	if f.SupersedeResolved {
		return true // a separate decision is never swallowed (ADR 0018)
	}
	return f.Escalation != nil && latest.ResolvedAt().Before(f.Escalation.Deadline)
}

// touch is the dedup touch of latest: a plain touch keeps the frozen
// opening payload (ADR 0002); a RefreshPayload fact records its own.
func (f Fact) touch(latest *exceptioncase.Case, in exceptioncase.OpenInput) (*exceptioncase.Case, error) {
	if !f.RefreshPayload {
		return exceptioncase.OpenOrTouch(latest, in)
	}
	// Unreachable today: decide found latest BY in.Key. Kept as the same
	// guard exceptioncase.OpenOrTouch applies, so a future caller that
	// passes an unrelated case fails loudly instead of touching it.
	if in.Key != latest.Key() {
		return nil, exceptioncase.ErrKeyMismatch
	}
	if err := latest.TouchWithPayload(in.At, in.Payload); err != nil {
		return nil, err
	}
	return latest, nil
}

// policyType is the source type the policy is looked up under.
func (f Fact) policyType() string {
	if f.PolicyType != "" {
		return f.PolicyType
	}
	return f.SourceType
}

// atomically runs fn inside uow when one is wired, unwrapped otherwise
// (memory wiring, tests). A nil UnitOfWork is tolerated by contract.
func atomically(ctx context.Context, uow ports.UnitOfWork, fn func(ctx context.Context) error) error {
	if uow == nil {
		return fn(ctx)
	}
	return uow.Do(ctx, fn)
}
