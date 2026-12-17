package exceptioncase

import (
	"bytes"
	"time"

	"github.com/claudioed/exception-management/internal/domain/shared"
)

// Touch records one more arrival of the source fact: occurrence + 1 and
// lastSeenAt advanced, with a TOUCHED audit entry and no domain event (the
// occurrence count and audit trail ARE the record).
func (c *Case) Touch(at time.Time) error {
	if at.IsZero() {
		return ErrNoTimestamp
	}
	c.occurrence++
	c.lastSeenAt = at.UTC()
	c.version++
	c.record(ActionTouched, shared.System(), c.lastSeenAt)
	return nil
}

// TouchWithPayload is Touch for a source whose every emission is its own
// decision (ADR 0018): the same transition also records the arriving
// payload, so the case shows the latest source fact instead of only the
// first. A resolved case keeps the payload it was resolved with (the
// occurrence still counts). An empty payload is refused before anything
// changes.
func (c *Case) TouchWithPayload(at time.Time, payload []byte) error {
	if len(payload) == 0 {
		return ErrEmptySourcePayload
	}
	if err := c.Touch(at); err != nil {
		return err
	}
	if c.status != StatusResolved {
		c.sourcePayload = bytes.Clone(payload)
	}
	return nil
}

// Triage sets or changes the severity and queue. An OPEN case moves to
// TRIAGED; a triaged, assigned or escalated case keeps its status (the
// change never moves a case backwards). Rejected on a resolved case.
func (c *Case) Triage(severity shared.Severity, queue string, actor shared.Actor, at time.Time) error {
	if err := c.commandable(); err != nil {
		return err
	}
	if !severity.Valid() {
		return ErrInvalidSeverity
	}
	if shared.IsBlank(queue) {
		return ErrBlankQueue
	}
	if err := validCommand(actor, at); err != nil {
		return err
	}
	c.severity = severity
	c.queue = queue
	if c.status == StatusOpen {
		c.status = StatusTriaged
	}
	c.version++
	c.record(ActionTriaged, actor, at.UTC())
	c.raise(ExceptionTriaged{Header: c.header(at), Severity: c.severity, Queue: c.queue, Actor: actor})
	return nil
}

// Assign gives the case an owner and moves it to ASSIGNED (a forward move
// from OPEN or TRIAGED, a reassignment from ASSIGNED). Rejected on a
// resolved case.
func (c *Case) Assign(assignee string, actor shared.Actor, at time.Time) error {
	if err := c.commandable(); err != nil {
		return err
	}
	if !shared.ValidText(assignee) {
		return ErrBlankAssignee
	}
	if err := validCommand(actor, at); err != nil {
		return err
	}
	c.assignee = assignee
	c.status = StatusAssigned
	c.version++
	c.record(ActionAssigned, actor, at.UTC())
	c.raise(ExceptionAssigned{Header: c.header(at), Assignee: c.assignee, Actor: actor})
	return nil
}

// Resolve records the resolution code, the root cause and an optional note,
// and moves the case to RESOLVED — terminal: every later command fails with
// ErrCaseClosed (the 409-class error of ADR 0002).
func (c *Case) Resolve(code, rootCause, note string, actor shared.Actor, at time.Time) error {
	if err := c.commandable(); err != nil {
		return err
	}
	if !shared.ValidText(code) {
		return ErrBlankResolutionCode
	}
	if !shared.ValidText(rootCause) {
		return ErrBlankRootCause
	}
	// The contract (apis/openapi.yaml) makes both "a code, not prose":
	// ^[A-Z0-9_]+$. The REST adapter already refuses anything else; the
	// aggregate holds the same line for every caller. Only a MANUAL
	// resolution is checked: AutoResolve records the policy's own code and
	// the correlated CloudEvents type as the root cause, which is a full
	// type name by design.
	if !shared.ValidCode(code) {
		return ErrInvalidResolutionCode
	}
	if !shared.ValidCode(rootCause) {
		return ErrInvalidRootCause
	}
	if err := validCommand(actor, at); err != nil {
		return err
	}
	utc := at.UTC()
	c.status = StatusResolved
	c.resolution = resolution{code: code, rootCause: rootCause, note: note, at: utc, actor: actor}
	c.version++
	c.record(ActionResolved, actor, utc)
	c.raise(ExceptionResolved{
		Header:         c.header(at),
		ResolutionCode: c.resolution.code,
		RootCause:      c.resolution.rootCause,
		Note:           c.resolution.note,
		Actor:          actor,
	})
	return nil
}

// Escalate sets the ESCALATED flag and raises ExceptionEscalated exactly
// once per case. It never changes the status and never blocks a later
// transition. A no-op (false, nil) on an already-escalated or resolved
// case; an error before the SLA deadline or on a zero timestamp.
func (c *Case) Escalate(at time.Time) (bool, error) {
	if at.IsZero() {
		return false, ErrNoTimestamp
	}
	if c.status == StatusResolved || c.escalated {
		return false, nil
	}
	if !c.BreachesAt(at) {
		return false, ErrNotBreached
	}
	c.flagEscalated(at)
	return true, nil
}

// EscalateOnSourceFact sets the ESCALATED flag because the source itself
// reported the anomaly worse than at open (ADR 0019: an acknowledgement
// that went OVERDUE), whatever the SLA clock says. Like Escalate it raises
// ExceptionEscalated at most once per case and never changes the status; a
// no-op (false, nil) on an already-escalated or resolved case. The flag is
// never cleared, so a later, milder fact cannot de-escalate the case.
func (c *Case) EscalateOnSourceFact(at time.Time) (bool, error) {
	if at.IsZero() {
		return false, ErrNoTimestamp
	}
	if c.status == StatusResolved || c.escalated {
		return false, nil
	}
	c.flagEscalated(at)
	return true, nil
}

// flagEscalated is the one escalation write: flag, version, audit, event.
func (c *Case) flagEscalated(at time.Time) {
	c.escalated = true
	c.version++
	c.record(ActionEscalated, shared.System(), at.UTC())
	c.raise(ExceptionEscalated{Header: c.header(at), SLADueAt: c.SLADueAt()})
}

// AutoResolve closes the case the way a declarative policy rule does
// (ADR 0002): the rule's derived id and the correlated fact's full type and
// id are recorded, the audit actor is the policy, and the case becomes
// RESOLVED (terminal). Never agent-initiated. The optional note (ADR 0012)
// carries the closing fact's outcome — e.g. a held-stock disposition — onto
// the resolution record; a missing or blank note records none, so the
// existing callers are unchanged.
func (c *Case) AutoResolve(ruleID, correlatedType, correlatedEventID string, at time.Time, note ...string) error {
	if err := c.commandable(); err != nil {
		return err
	}
	if !shared.ValidText(ruleID) {
		return ErrBlankRuleID
	}
	if !shared.ValidText(correlatedType) || !shared.ValidText(correlatedEventID) {
		return ErrBlankCorrelation
	}
	if at.IsZero() {
		return ErrNoTimestamp
	}
	resolutionNote := ""
	if len(note) > 0 && !shared.IsBlank(note[0]) {
		resolutionNote = note[0]
	}
	utc := at.UTC()
	actor := shared.Actor{Kind: shared.ActorPolicy, Name: ruleID}
	c.status = StatusResolved
	c.resolution = resolution{
		code:      "AUTO_RESOLVED",
		rootCause: correlatedType,
		note:      resolutionNote,
		at:        utc,
		actor:     actor,
		auto:      &autoResolution{ruleID: ruleID, correlatedType: correlatedType, correlatedEventID: correlatedEventID},
	}
	c.version++
	c.record(ActionAutoResolved, actor, utc)
	c.raise(ExceptionAutoResolved{
		Header:            c.header(at),
		RuleID:            ruleID,
		CorrelatedType:    correlatedType,
		CorrelatedEventID: correlatedEventID,
		Note:              resolutionNote,
	})
	return nil
}

// commandable rejects every command on a terminal case.
func (c *Case) commandable() error {
	if c.status == StatusResolved {
		return ErrCaseClosed
	}
	return nil
}

// validCommand checks what every operator command needs: a valid actor and
// a timestamp.
func validCommand(actor shared.Actor, at time.Time) error {
	if !actor.Valid() {
		return ErrInvalidActor
	}
	if at.IsZero() {
		return ErrNoTimestamp
	}
	return nil
}
