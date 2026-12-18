package usecases

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/claudioed/exception-management/internal/application/ports"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// ManualExceptionType is the one source type an operator may open a case
// under (ADR 0017). It is NOT a producer's type: a person can never forge a
// fact a producer context owns. Its policy row comes from migration 0010.
const ManualExceptionType = "com.warehouse.wes.exception-management.exceptioncase.ManualException"

var (
	// ErrManualSourceTypeNotAllowed is a manual open under a source type
	// outside ManualSourceTypes (422 at the edge).
	ErrManualSourceTypeNotAllowed = errors.New("usecases: the source type cannot be opened by hand")
	// ErrExceptionAlreadyOpen is a manual open whose dedup key already owns
	// a case (open, or resolved: the key spans a case's life, ADR 0002)
	// opened by something else: the manual lane never touches a case (409
	// at the edge).
	ErrExceptionAlreadyOpen = errors.New("usecases: an open case already exists for the dedup key")
	// ErrBlankNote is a manual open without the operator's note.
	ErrBlankNote = errors.New("usecases: a manual case needs a note")
)

// ManualSourceTypes is the allow-list of operator-lane source types.
var ManualSourceTypes = []string{ManualExceptionType}

// ManualOpen is one operator's assertion of an anomaly.
type ManualOpen struct {
	SourceType    string
	SourceSubject string
	SiteID        string
	Note          string
	// Details is the operator's optional JSON object (nil = none).
	Details json.RawMessage
	// IdempotencyKey seeds the SourceEventID, so a retry that lost its
	// stored answer still replays the case instead of failing.
	IdempotencyKey string
	// Actor is the operator id (the X-Actor header).
	Actor string
}

// OpenManualException opens a case an operator asserted by hand (ADR 0017,
// the narrow lane that supersedes ADR 0001's "no manual creation"): only for
// an allow-listed manual source type with a declared policy, never touching
// an existing case, recording the operator on the audit entry and the event.
type OpenManualException struct {
	Cases      ports.ExceptionCaseRepo
	Policies   ports.ExceptionPolicyRepo
	Events     ports.EventPublisher
	IDs        ports.IDGen
	Clock      ports.Clock
	UnitOfWork ports.UnitOfWork
	Metrics    ports.CaseMetrics // nil records nothing
}

// Execute opens the case and counts the outcome once.
func (uc *OpenManualException) Execute(ctx context.Context, in ManualOpen) (*exceptioncase.Case, error) {
	c, outcome, err := uc.decide(ctx, in)
	var m ports.CaseMetrics = noCaseMetrics{}
	if uc.Metrics != nil {
		m = uc.Metrics
	}
	recordOutcome(ctx, m, c, outcome, err)
	return c, err
}

func (uc *OpenManualException) decide(ctx context.Context, in ManualOpen) (*exceptioncase.Case, openOutcome, error) {
	req, err := in.validate()
	if err != nil {
		return nil, 0, err
	}
	policy, err := uc.Policies.Get(ctx, in.SourceType)
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil, 0, fmt.Errorf("%w: %s", ErrPolicyUndeclared, in.SourceType)
		}
		return nil, 0, err
	}
	existing, err := uc.Cases.FindOpenByDedupKey(ctx, req.key)
	if err != nil && !errors.Is(err, ports.ErrNotFound) {
		return nil, 0, err
	}
	if existing != nil {
		if existing.SourceEventID() == req.eventID {
			return existing, replayedCase, nil // a retry of this very request
		}
		return nil, 0, ErrExceptionAlreadyOpen
	}
	c, err := exceptioncase.OpenManual(exceptioncase.OpenInput{
		CaseID:        uc.IDs.NewCaseID(),
		Key:           req.key,
		Severity:      policy.Severity(),
		Queue:         policy.Queue(),
		SLAMinutes:    policy.SLAMinutes(),
		SourceEventID: req.eventID,
		Payload:       req.payload,
		At:            uc.Clock.Now(),
	}, req.actor)
	if err != nil {
		return nil, 0, err
	}
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if err := uc.Cases.Save(ctx, c); err != nil {
			return err
		}
		return uc.Events.PublishCaseEvents(ctx, c.DomainEvents()...)
	})
	if errors.Is(err, ErrOpenCaseExists) {
		return nil, 0, fmt.Errorf("%w: %w", ErrExceptionAlreadyOpen, err) // lost the race to another writer
	}
	if err != nil {
		return nil, 0, err
	}
	return c, openedCase, nil
}

// manualRequest is a ManualOpen that passed validation, in domain terms.
type manualRequest struct {
	actor   shared.Actor
	key     shared.DedupKey
	payload []byte
	eventID string
}

// validate checks the request without touching a repository.
func (in ManualOpen) validate() (manualRequest, error) {
	if !isManualType(in.SourceType) {
		return manualRequest{}, fmt.Errorf("%w: %s", ErrManualSourceTypeNotAllowed, in.SourceType)
	}
	actor, err := shared.Operator(in.Actor)
	if err != nil || strings.EqualFold(strings.TrimSpace(in.Actor), "system") {
		return manualRequest{}, shared.ErrBlankActor
	}
	if !shared.ValidText(in.Note) {
		return manualRequest{}, ErrBlankNote
	}
	key, err := shared.NewDedupKey(in.SourceType, in.SourceSubject, in.SiteID)
	if err != nil {
		return manualRequest{}, err
	}
	payload, err := manualPayload(in, actor)
	if err != nil {
		return manualRequest{}, err
	}
	return manualRequest{actor: actor, key: key, payload: payload, eventID: manualEventID(in.IdempotencyKey)}, nil
}

func isManualType(t string) bool {
	for _, allowed := range ManualSourceTypes {
		if t == allowed {
			return true
		}
	}
	return false
}

// manualEventID derives the SourceEventID from the Idempotency-Key: the same
// key always yields the same id.
func manualEventID(idempotencyKey string) string {
	sum := sha256.Sum256([]byte(idempotencyKey))
	return "manual-" + hex.EncodeToString(sum[:16])
}

// manualPayload is the frozen source payload: the operator's fields plus the
// marker that lets analytics separate manual from fact-driven cases.
func manualPayload(in ManualOpen, actor shared.Actor) ([]byte, error) {
	p := map[string]any{"manual": true, "opened_by": actor.String(), "note": in.Note}
	if len(in.Details) > 0 {
		var details map[string]any
		if err := json.Unmarshal(in.Details, &details); err != nil || details == nil {
			return nil, exceptioncase.ErrEmptySourcePayload
		}
		p["details"] = details
	}
	return json.Marshal(p)
}
