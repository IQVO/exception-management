package kafka

import (
	"context"
	"log/slog"

	ce "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/exception-management/internal/application/usecases"
)

// MaterialFlowControlTopic is material-flow-control's integration topic
// (ADR 0016). Only the two types below are acted on; every other type on it
// stays ignored (the sibling's area-restriction facts are added here later).
const MaterialFlowControlTopic = "warehouse.material-flow-control.events"

// The material-flow-control types this service acts on, byte-identical to
// the producer's AsyncAPI.
const (
	TypeContainerSentToClarification = "com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification"
	TypeTransportFailed              = "com.warehouse.wes.material-flow-control.transportorder.TransportFailed"
)

// Skip reasons counted on the Tier 2 case counter's rejected path (ADR 0016):
// a deliberate skip, not a failure.
const (
	skipReasonTransportClarification = "wcs-transport-failed-clarification-skipped"
	skipReasonTransportCancelled     = "wcs-transport-failed-cancelled-skipped"
	skipReasonTransportUnknown       = "wcs-transport-failed-unknown-reason-skipped"
)

// containerSentToClarificationData mirrors the pinned payload. The dedup
// subject is `container_id`; a held container raises no second event (MFC
// ruling P4-R5) and the payload carries no site, so the site stays empty.
type containerSentToClarificationData struct {
	ContainerID string `json:"container_id"`
}

// transportFailedData mirrors the pinned TransportFailed payload. The dedup
// subject is `transport_order_id` (a retry takes a new request id under a
// new order); `reason` selects whether it is an exception at all.
type transportFailedData struct {
	TransportOrderID string `json:"transport_order_id"`
	Reason           string `json:"reason"`
}

// MaterialFlowControlExceptionsHandlers maps material-flow-control's two
// consumed types to the open-or-touch use case (ADR 0016).
// ContainerSentToClarification opens one case per held container.
// TransportFailed opens one per transport order for SUBSYSTEM_FAULT and
// TIMEOUT; CLARIFICATION (the clarification fact already opens the case) and
// CANCELLED (a WES-requested cancel is no exception) return nil, counted
// through metrics when given. No auto-resolve in v1: a person closes the case.
func MaterialFlowControlExceptionsHandlers(consume *usecases.ConsumeFact, logger *slog.Logger, metrics ...skipCounter) map[string]HandlerFunc {
	logger = defaultLogger(logger)
	var counter skipCounter
	if len(metrics) > 0 {
		counter = metrics[0]
	}
	return map[string]HandlerFunc{
		TypeContainerSentToClarification: func(ctx context.Context, e ce.Event) error {
			d, err := decodeData[containerSentToClarificationData](e)
			if err != nil {
				return err
			}
			return openFact(ctx, consume, logger, e, d.ContainerID)
		},
		TypeTransportFailed: func(ctx context.Context, e ce.Event) error {
			d, err := decodeData[transportFailedData](e)
			if err != nil {
				return err
			}
			switch d.Reason {
			case "SUBSYSTEM_FAULT", "TIMEOUT":
				return openFact(ctx, consume, logger, e, d.TransportOrderID)
			case "CLARIFICATION":
				return skipTransport(ctx, logger, counter, e, skipReasonTransportClarification)
			case "CANCELLED":
				return skipTransport(ctx, logger, counter, e, skipReasonTransportCancelled)
			}
			return skipTransport(ctx, logger, counter, e, skipReasonTransportUnknown)
		},
	}
}

// skipCounter counts a deliberate skip; ports.CaseMetrics satisfies it.
type skipCounter interface {
	CaseRejected(ctx context.Context, reason string)
}

func openFact(ctx context.Context, consume *usecases.ConsumeFact, logger *slog.Logger, e ce.Event, subject string) error {
	f, err := fact(e, subject, "")
	if err != nil {
		return err
	}
	return apply(ctx, logger, e, func() (usecases.Outcome, error) { return consume.Execute(ctx, f) })
}

func skipTransport(ctx context.Context, logger *slog.Logger, counter skipCounter, e ce.Event, reason string) error {
	if counter != nil {
		counter.CaseRejected(ctx, reason)
	}
	logger.InfoContext(ctx, "fact skipped by design", "type", sanitizeLog(e.Type()), "event_id", sanitizeLog(e.ID()), "reason", reason)
	return nil
}

// NewMaterialFlowControlExceptionsConsumer reads material-flow-control's
// topic under groupID (MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP, never
// a literal).
func NewMaterialFlowControlExceptionsConsumer(brokers []string, groupID string, consume *usecases.ConsumeFact, logger *slog.Logger, metrics ...skipCounter) *Consumer {
	return newConsumer("material flow control exceptions consumer", brokers, MaterialFlowControlTopic, groupID,
		MaterialFlowControlExceptionsHandlers(consume, logger, metrics...), logger)
}

// NewMaterialFlowControlExceptionsConsumerForTopic is the same on an
// explicit topic (the integration tests' unique topics).
func NewMaterialFlowControlExceptionsConsumerForTopic(brokers []string, topic, groupID string, consume *usecases.ConsumeFact, logger *slog.Logger) *Consumer {
	return newConsumer("material flow control exceptions consumer", brokers, topic, groupID,
		MaterialFlowControlExceptionsHandlers(consume, logger), logger)
}
