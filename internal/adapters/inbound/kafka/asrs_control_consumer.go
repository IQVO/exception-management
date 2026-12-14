package kafka

import (
	"context"
	"log/slog"

	ce "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// AsrsControlTopic is asrs-control's integration topic (ADR 0020). Only the
// two position-block types are acted on; every other type stays ignored.
const AsrsControlTopic = "warehouse.asrs-control.events"

// The asrs-control types this service acts on, byte-identical to the
// producer's AsyncAPI.
const (
	TypeStoragePositionBlocked   = "com.warehouse.wes.asrs-control.positionblock.StoragePositionBlocked"
	TypeStoragePositionUnblocked = "com.warehouse.wes.asrs-control.positionblock.StoragePositionUnblocked"
)

// positionBlockData mirrors the part of both pinned payloads the handlers
// read. The case key is the opaque `block_id`: the producer
// never publishes the rack position, and a re-block takes a new id. The
// AS/RS, storage job and reason stay in the frozen payload only.
type positionBlockData struct {
	BlockID string `json:"block_id"`
}

// AsrsControlExceptionsHandlers maps asrs-control's position-block facts
// (ADR 0020): StoragePositionBlocked opens or touches one case per block;
// StoragePositionUnblocked auto-resolves it. An Unblocked with no case (it
// arrived first, or the block predates this consumer) opens nothing and is
// logged at INFO — not a failure.
func AsrsControlExceptionsHandlers(consume *usecases.ConsumeFact, closer *usecases.AutoResolveOnClosingFact, logger *slog.Logger) map[string]HandlerFunc {
	logger = defaultLogger(logger)
	return map[string]HandlerFunc{
		TypeStoragePositionBlocked: func(ctx context.Context, e ce.Event) error {
			d, err := decodeData[positionBlockData](e)
			if err != nil {
				return err
			}
			return openFact(ctx, consume, logger, e, d.BlockID)
		},
		TypeStoragePositionUnblocked: func(ctx context.Context, e ce.Event) error {
			d, err := decodeData[positionBlockData](e)
			if err != nil {
				return err
			}
			if !shared.ValidText(d.BlockID) {
				return &deadLetterError{cause: skipf("payload of %s carries no block_id", e.Type())}
			}
			return closeBlock(ctx, closer, logger, e, d.BlockID)
		},
	}
}

// closeBlock runs the closer for one Unblocked fact and logs its outcome.
func closeBlock(ctx context.Context, closer *usecases.AutoResolveOnClosingFact, logger *slog.Logger, e ce.Event, blockID string) error {
	outcome, err := closer.Execute(ctx, usecases.ClosingFact{
		EventID: e.ID(), CaseSourceType: TypeStoragePositionBlocked, Subject: blockID,
		ClosingType: TypeStoragePositionUnblocked, Note: "position unblocked",
	})
	if err != nil {
		return err
	}
	if outcome == usecases.OutcomeNoMatch {
		logger.InfoContext(ctx, "no case for the position block; committing past",
			"type", sanitizeLog(e.Type()), "event_id", sanitizeLog(e.ID()), "block_id", sanitizeLog(blockID))
		return nil
	}
	logger.InfoContext(ctx, "fact consumed", "type", sanitizeLog(e.Type()), "event_id", sanitizeLog(e.ID()),
		"subject", sanitizeLog(e.Subject()), "outcome", sanitizeLog(string(outcome)))
	return nil
}

// NewAsrsControlExceptionsConsumer reads asrs-control's topic under groupID
// (ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP, never a literal).
func NewAsrsControlExceptionsConsumer(brokers []string, groupID string, consume *usecases.ConsumeFact, closer *usecases.AutoResolveOnClosingFact, logger *slog.Logger) *Consumer {
	return newConsumer("asrs control exceptions consumer", brokers, AsrsControlTopic, groupID,
		AsrsControlExceptionsHandlers(consume, closer, logger), logger)
}
