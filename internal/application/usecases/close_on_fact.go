package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/exception-management/internal/application/ports"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// ClosingFact is one consumed fact that ends the anomaly a case was opened
// for (ADR 0020: a StoragePositionUnblocked ends its StoragePositionBlocked
// case). CaseSourceType and Subject name the case's dedup key (the site
// part is empty); ClosingType is the fact's FULL CloudEvents type; Note is
// the resolution note.
type ClosingFact struct {
	EventID        string
	CaseSourceType string
	Subject        string
	ClosingType    string
	Note           string
}

// AutoResolveOnClosingFact auto-resolves the case of a closing fact's
// subject. The close is definitional (no policy rule is consulted); the
// rule id is derived as `<case source type>-><closing type>`. The
// CloudEvents id is claimed in the SAME unit of work as the effect.
type AutoResolveOnClosingFact struct {
	Processed  ports.ProcessedEvents
	Cases      ports.ExceptionCaseRepo
	Events     ports.EventPublisher
	Clock      ports.Clock
	UnitOfWork ports.UnitOfWork
}

// Execute applies the closing fact: no-match when no case exists for the
// subject (nothing is opened), duplicate for a replayed id or a case
// already resolved, applied when it closed the case.
func (uc *AutoResolveOnClosingFact) Execute(ctx context.Context, f ClosingFact) (Outcome, error) {
	if f.EventID == "" {
		return "", fmt.Errorf("%w", ErrNoEventID)
	}
	if !shared.ValidText(f.ClosingType) {
		return "", fmt.Errorf("closing type: %w", shared.ErrBlankSourceType)
	}
	key, err := shared.NewDedupKey(f.CaseSourceType, f.Subject, "")
	if err != nil {
		return "", err
	}
	outcome := OutcomeApplied
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		outcome, err = uc.claimAndClose(ctx, f, key)
		return err
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}

// claimAndClose is the unit-of-work body.
func (uc *AutoResolveOnClosingFact) claimAndClose(ctx context.Context, f ClosingFact, key shared.DedupKey) (Outcome, error) {
	claimed, err := uc.Processed.Claim(ctx, f.EventID)
	if err != nil {
		return "", fmt.Errorf("claim processed event: %w", err)
	}
	if !claimed {
		return OutcomeDuplicate, nil
	}
	latest, err := uc.Cases.FindOpenByDedupKey(ctx, key)
	if errors.Is(err, ports.ErrNotFound) {
		return OutcomeNoMatch, nil // the claim still commits; no phantom case
	}
	if err != nil {
		return "", err
	}
	if latest.Status() == exceptioncase.StatusResolved {
		return OutcomeDuplicate, nil
	}
	ruleID := f.CaseSourceType + "->" + f.ClosingType
	if err := latest.AutoResolve(ruleID, f.ClosingType, f.EventID, uc.Clock.Now(), f.Note); err != nil {
		return "", err
	}
	if err := uc.Cases.Save(ctx, latest); err != nil {
		return "", err
	}
	return OutcomeApplied, uc.Events.PublishCaseEvents(ctx, latest.DomainEvents()...)
}
