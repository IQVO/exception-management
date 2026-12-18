package kafka_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/analytics/report"
	"github.com/claudioed/exception-management/internal/application/usecases"
)

// fuzzDLQ is a never-failing dead-letter writer.
type fuzzDLQ struct{}

func (fuzzDLQ) WriteDeadLetter(context.Context, string, kafkago.Message, error) error { return nil }
func (fuzzDLQ) Close() error                                                          { return nil }

// fuzzProjection is a never-failing analytics projection.
type fuzzProjection struct{}

func (fuzzProjection) Apply(context.Context, report.Event) (bool, error) { return true, nil }

// fuzzBuilders builds every consumer of this service (the thirteen fact consumers and the analytics consumer)
// over a world of in-memory, never-failing fakes.
var fuzzBuilders = []func(w *consumeWorld) map[string]kafka.HandlerFunc{
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.FulfillmentHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		closer := &usecases.AutoResolveOnClosingFact{Processed: memory.NewProcessedEvents(), Cases: w.cases, Events: w.events, Clock: memory.Clock{T: w.now}}
		return kafka.AsrsControlExceptionsHandlers(w.consume, closer, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.CartonDiscrepancyHandlers(&usecases.OpenCartonDiscrepancy{Consume: w.consume}, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.DockSchedulingExceptionsHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.HeldStockHandlers(w.consume, w.settle, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.InventoryExceptionsHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.MaterialFlowControlExceptionsHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.NetworkFulfillmentHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.OrderCorrelationHandlers(w.correlate, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.OutboundShippingHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.ReturnsExceptionsHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.WorkPlanningHandlers(w.consume, slog.Default())
	},
	func(w *consumeWorld) map[string]kafka.HandlerFunc {
		checks := &usecases.OpenYardCheckDiscrepancies{Processed: w.consume.Processed, OpenOrTouch: w.consume.OpenOrTouch}
		return kafka.YardExceptionsHandlers(w.consume, checks, slog.Default())
	},
	func(*consumeWorld) map[string]kafka.HandlerFunc {
		return kafka.NewAnalyticsConsumer([]string{"b:9092"}, "t.analytics", "g", fuzzProjection{}, slog.Default()).Handlers
	},
}

// fuzzSourceTypes are the policy source types declared in every fuzz world: every handled type, so a payload
// reaches the use case instead of stopping at "no policy declared", plus the carton routes.
var fuzzSourceTypes = sync.OnceValue(func() []string {
	keys := &consumeWorld{consume: &usecases.ConsumeFact{OpenOrTouch: &usecases.OpenOrTouchException{}}}
	var types []string
	for _, build := range fuzzBuilders {
		for typ := range build(keys) {
			types = append(types, typ)
		}
	}
	types = append(types, usecases.RouteProblemSolve, usecases.RouteReceivingLead)
	slices.Sort(types)
	return slices.Compact(types)
})

// fuzzConsumer builds consumer number which (modulo the count) in a fresh world. The DLQ is wired only when asked,
// so a poison message is either returned (dlq) or committed past (nil). With declared false no policy exists, so a
// well-formed fact is the "no policy declared" skip (committed past) instead of opening a case.
func fuzzConsumer(t *testing.T, which uint8, dlq, declared bool) *kafka.Consumer {
	t.Helper()
	var sourceTypes []string
	if declared {
		sourceTypes = fuzzSourceTypes()
	}
	w := newConsumeWorld(t, sourceTypes...)
	c := &kafka.Consumer{
		Name: "fuzz consumer", Topic: "t", Logger: slog.New(slog.DiscardHandler),
		Handlers: fuzzBuilders[int(which)%len(fuzzBuilders)](w),
	}
	if dlq {
		c.DLQ = fuzzDLQ{}
	}
	return c
}

// fuzzTypes are the types the consumer handles, plus one it does not.
func fuzzTypes(c *kafka.Consumer) []string {
	types := make([]string, 0, len(c.Handlers)+1)
	for typ := range c.Handlers {
		types = append(types, typ)
	}
	slices.Sort(types)
	return append(types, "com.warehouse.somebody.else.Unrelated")
}

func fuzzEnvelope(typ, id, subject string, data []byte) ([]byte, bool) {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ, "subject": subject,
		"time": "2026-11-14T10:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	raw, err := json.Marshal(env)
	return raw, err == nil
}

// FuzzConsumersExceptionManagementEventData drives every real consumer (real use cases over the in-memory
// doubles, never-failing fakes, every handled source type declared) with a well-formed CloudEvents 1.0 envelope
// around ANY data payload. It never panics, and the outcome is either nil (applied, duplicate, skipped) or the
// poison classification (dead-lettered). A retryable error would make the run loop spin on a message that can
// never succeed (a world with no declared policy turns a well-formed fact into the "no policy" skip, also nil).
// Delivering the same event again gives the same outcome class (the processed-event claim makes a
// replay a no-op; poison stays poison).
func FuzzConsumersExceptionManagementEventData(f *testing.F) {
	seeds := []struct {
		consumer, typ uint8 // typ indexes the consumer's sorted handler types
		data          string
	}{
		{0, 0, `{"task_id":"task-8a1f","order_ref":"wu-8a1f","task_type":"PICK","cpt":"2026-09-30T14:55:00Z"}`},
		{0, 1, `{"package_id":"pkg-1"}`},
		{1, 0, `{"block_id":"blk-1","asrs_id":"ASRS1"}`},
		{2, 0, `{"receipt_id":"rcpt-7","sscc":"003","kind":"MissingCarton"}`},
		{4, 0, `{"held_unit_id":"hu-1"}`},
		{4, 1, `{"held_unit_id":"hu-1","disposition":"REWORK"}`},
		{8, 0, `{"order_id":"ord-1","reason":"x"}`},
		{12, 0, `{"yard_check_id":"yck-1","site_id":"S1","discrepancies":[{"kind":"MISSING","location_code":"SPOT-1"}]}`},
		{13, 0, `{"case_id":"c-1","source_type":"t","source_subject":"s","severity":"HIGH","queue":"q","sla_due_at":"2026-11-14T10:00:00Z","version":1}`},
		{0, 0, `[1]`}, {1, 0, `null`}, {2, 0, `{"kind":1}`}, {3, 0, `{"lines":[{}]}`}, {13, 1, `{"sla_due_at":"x"}`},
	}
	for _, s := range seeds {
		f.Add(s.consumer, s.typ, []byte(s.data), false)
		f.Add(s.consumer, s.typ, []byte(s.data), true)
	}
	f.Fuzz(func(t *testing.T, which, typeIdx uint8, data []byte, undeclared bool) {
		c := fuzzConsumer(t, which, true, !undeclared)
		types := fuzzTypes(c)
		typ := types[int(typeIdx)%len(types)]
		raw, ok := fuzzEnvelope(typ, "ev-1", "subject-1", data)
		if !ok {
			t.Skip()
		}
		first := c.HandleMessage(t.Context(), raw)
		if first != nil && !kafka.IsPoison(first) {
			t.Fatalf("%s %d returned a retryable error %v for %s data %q", c.Name, which, first, typ, data)
		}
		again := c.HandleMessage(t.Context(), raw)
		if (first == nil) != (again == nil) {
			t.Fatalf("delivery 1 = %v, delivery 2 = %v for %s data %q", first, again, typ, data)
		}
	})
}

// FuzzConsumersExceptionManagementRawMessage: any bytes on a source topic never panic a consumer and are
// committed past (nil): not-a-CloudEvent is skipped, an unknown type is ignored, and a poison message with no
// DLQ wired is WARNed and committed past.
func FuzzConsumersExceptionManagementRawMessage(f *testing.F) {
	f.Add(uint8(0), []byte(`{}`))
	f.Add(uint8(1), []byte(`not json`))
	f.Add(uint8(2), []byte{0x00, 0xff, '{'})
	f.Add(uint8(13), []byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t"}`))
	f.Add(uint8(3), []byte(`{"event_id":"e-1","event_type":"TaskCPTMissed"}`))
	// a well-formed event of a handled type whose data can never be applied: poison, committed past without a DLQ
	poison, _ := fuzzEnvelope(kafka.TypeTaskCPTMissed, "ev-1", "s", []byte(`[1]`))
	f.Add(uint8(0), poison)
	f.Fuzz(func(t *testing.T, which uint8, raw []byte) {
		c := fuzzConsumer(t, which, false, true)
		if err := c.HandleMessage(t.Context(), raw); err != nil {
			t.Fatalf("%s %d returned %v for raw %q", c.Name, which, err, raw)
		}
	})
}
