package kafka_test

import (
	"context"
	"log/slog"
	"testing"

	ce "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// TestNetworkFulfillmentHandlers_KeyOnNetworkRefAndSite: both consumed
// types dedupe on (type, networkRef, siteId) — the site part is NOT empty
// here, so the same networkRef at two sites is two cases.
func TestNetworkFulfillmentHandlers_KeyOnNetworkRefAndSite(t *testing.T) {
	w := newConsumeWorld(t,
		kafka.TypeAcknowledgementDeadlineAtRisk, kafka.TypeOrphanedHoldCancelled)
	handlers := kafka.NetworkFulfillmentHandlers(w.consume, slog.Default())
	ctx := context.Background()

	risk := producerEvent(t, "e-risk", "/warehouse/network-fulfillment",
		kafka.TypeAcknowledgementDeadlineAtRisk, "po-1",
		`{"networkRef":"po-1","siteId":"site-1","acknowledgeBy":"2026-10-21T10:00:00Z","at":"2026-10-21T09:40:00Z"}`)
	if err := handlers[kafka.TypeAcknowledgementDeadlineAtRisk](ctx, risk); err != nil {
		t.Fatalf("AcknowledgementDeadlineAtRisk: %v", err)
	}
	openCase(t, w, kafka.TypeAcknowledgementDeadlineAtRisk, "po-1", "site-1")

	orphaned := producerEvent(t, "e-orph", "/warehouse/network-fulfillment",
		kafka.TypeOrphanedHoldCancelled, "po-2",
		`{"networkRef":"po-2","siteId":"site-2","localOrderId":"ord-9","acknowledgeBy":"2026-10-21T10:00:00Z","answer":"CANCELLED","at":"2026-10-21T09:59:00Z"}`)
	if err := handlers[kafka.TypeOrphanedHoldCancelled](ctx, orphaned); err != nil {
		t.Fatalf("OrphanedHoldCancelled: %v", err)
	}
	openCase(t, w, kafka.TypeOrphanedHoldCancelled, "po-2", "site-2")
}

// riskEvent is an AcknowledgementDeadlineAtRisk for po-1 at site-1 in the
// given phase ("" = the field absent).
func riskEvent(t *testing.T, id, phase string) ce.Event {
	t.Helper()
	field := ""
	if phase != "" {
		field = `"phase":"` + phase + `",`
	}
	return producerEvent(t, id, "/warehouse/network-fulfillment", kafka.TypeAcknowledgementDeadlineAtRisk, "po-1",
		`{"networkRef":"po-1","siteId":"site-1","acknowledgeBy":"2026-10-21T10:00:00Z",`+field+`"at":"2026-10-21T09:40:00Z"}`)
}

// riskCase reads po-1's case without openCase's first-occurrence checks.
func riskCase(t *testing.T, w *consumeWorld) *exceptioncase.Case {
	t.Helper()
	key, err := shared.NewDedupKey(kafka.TypeAcknowledgementDeadlineAtRisk, "po-1", "site-1")
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.cases.FindOpenByDedupKey(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestNetworkFulfillmentHandlers_OverduePhaseEscalates: APPROACHING opens
// the case as before (no flag); OVERDUE touches and escalates it; an
// APPROACHING that arrives after the OVERDUE one never clears the flag.
// An absent or unknown phase keeps the old behaviour (a touch).
func TestNetworkFulfillmentHandlers_OverduePhaseEscalates(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeAcknowledgementDeadlineAtRisk)
	handle := kafka.NetworkFulfillmentHandlers(w.consume, slog.Default())[kafka.TypeAcknowledgementDeadlineAtRisk]
	ctx := context.Background()
	steps := []struct {
		id, phase string
		escalated bool
	}{
		{"e-1", "APPROACHING", false},
		{"e-2", "", false},
		{"e-3", "LATER_PHASE", false},
		{"e-4", "OVERDUE", true},
		{"e-5", "APPROACHING", true},
	}
	for i, s := range steps {
		if err := handle(ctx, riskEvent(t, s.id, s.phase)); err != nil {
			t.Fatalf("%s: %v", s.id, err)
		}
		c := riskCase(t, w)
		if c.Occurrence() != int64(i+1) || c.Escalated() != s.escalated {
			t.Fatalf("after %s (%q): occurrence=%d escalated=%v, want %d/%v", s.id, s.phase, c.Occurrence(), c.Escalated(), i+1, s.escalated)
		}
	}
}

// TestNetworkFulfillmentHandlers_OverdueWithBadDeadlineIsPoison: an
// OVERDUE fact whose acknowledgeBy is not an RFC 3339 instant cannot be
// compared with a resolution: dead-lettered, nothing opened.
func TestNetworkFulfillmentHandlers_OverdueWithBadDeadlineIsPoison(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeAcknowledgementDeadlineAtRisk)
	c := &kafka.Consumer{
		Name: "network fulfillment exceptions consumer", Topic: kafka.NetworkFulfillmentTopic,
		Handlers: kafka.NetworkFulfillmentHandlers(w.consume, slog.Default()), Logger: slog.Default(), DLQ: &recordingDLQ{},
	}
	e := producerEvent(t, "e-bad", "/warehouse/network-fulfillment", kafka.TypeAcknowledgementDeadlineAtRisk, "po-1",
		`{"networkRef":"po-1","siteId":"site-1","acknowledgeBy":"tomorrow","phase":"OVERDUE","at":"2026-10-21T09:40:00Z"}`)
	if err := c.HandleMessage(context.Background(), encode(t, e)); err == nil {
		t.Fatal("an OVERDUE fact with no usable deadline must be returned to the run loop for the dead letter")
	}
	if n := openCaseCount(t, w); n != 0 {
		t.Errorf("open cases = %d, want 0", n)
	}
}
