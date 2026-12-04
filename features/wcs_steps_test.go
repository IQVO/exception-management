package features_test

import (
	"context"
	"log/slog"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/cucumber/godog"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// registerWCSSteps drives the real material-flow-control handlers (ADR 0016)
// over the scenario's memory doubles.
func registerWCSSteps(sc *godog.ScenarioContext, w *world) {
	var handlers map[string]kafka.HandlerFunc
	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		handlers = nil
		return ctx, nil
	})
	send := func(typ, eventID, subject, data string) error {
		if handlers == nil {
			consume := &usecases.ConsumeFact{Processed: memory.NewProcessedEvents(), OpenOrTouch: w.uc.open}
			handlers = kafka.MaterialFlowControlExceptionsHandlers(consume, slog.Default())
		}
		e := ce.New(ce.CloudEventsVersionV1)
		e.SetID(eventID)
		e.SetSource("/warehouse/material-flow-control")
		e.SetType(typ)
		e.SetSubject(subject)
		e.SetTime(time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC))
		if err := e.SetData("application/json", []byte(data)); err != nil {
			return err
		}
		w.run(func() error {
			if err := handlers[typ](w.ctx, e); err != nil {
				return err
			}
			key, err := shared.NewDedupKey(typ, subject, "")
			if err != nil {
				return err
			}
			// No case under the key (a skipped reason) is not an error: the
			// scenario asserts the ExceptionOpened count.
			if c, err := w.cases.FindOpenByDedupKey(w.ctx, key); err == nil {
				w.caseID = c.ID()
			}
			return nil
		})
		return nil
	}
	sc.Step(`^a container clarification for container (\S+) with event id (\S+) arrives$`,
		func(container, eventID string) error {
			return send(kafka.TypeContainerSentToClarification, eventID, container,
				`{"container_id":"`+container+`","reason":"MISMATCH","detected_at_location":"WH1-AUTO-ASRS-ASRS1-01-00-OUT1","sent_at":"2026-11-20T08:00:00Z"}`)
		})
	sc.Step(`^a transport failure with reason (\S+) for order (\S+) with event id (\S+) arrives$`,
		func(reason, order, eventID string) error {
			return send(kafka.TypeTransportFailed, eventID, order,
				`{"transport_order_id":"`+order+`","transport_request_id":"task-2.1","container_id":"TOTE-2","purpose":"PUTAWAY","reason":"`+reason+`","failed_at":"2026-11-20T08:00:00Z"}`)
		})
}
