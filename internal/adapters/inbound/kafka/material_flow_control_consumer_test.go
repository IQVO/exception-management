package kafka_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
)

const mfcSource = "/warehouse/material-flow-control"

func mfcWorld(t *testing.T) (*consumeWorld, map[string]kafka.HandlerFunc) {
	t.Helper()
	w := newConsumeWorld(t, kafka.TypeContainerSentToClarification, kafka.TypeTransportFailed)
	return w, kafka.MaterialFlowControlExceptionsHandlers(w.consume, slog.Default())
}

func transportFailed(reason string) string {
	return `{"transport_order_id":"to-2","transport_request_id":"task-2.1","container_id":"TOTE-2","purpose":"PUTAWAY",` +
		`"reason":"` + reason + `","subsystem_reason":"ROBOT_BLOCKED","container_location":"WH1-RCV-DEC1","failed_at":"2026-11-20T08:00:00Z"}`
}

// TestMFCTypes_AreTheContractStrings pins the consumed type strings and the
// topic to material-flow-control's asyncapi (ADR 0016): a rename is a
// contract change, not a refactor.
func TestMFCTypes_AreTheContractStrings(t *testing.T) {
	if kafka.TypeContainerSentToClarification != "com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification" {
		t.Errorf("clarification type = %q", kafka.TypeContainerSentToClarification)
	}
	if kafka.TypeTransportFailed != "com.warehouse.wes.material-flow-control.transportorder.TransportFailed" {
		t.Errorf("transport failed type = %q", kafka.TypeTransportFailed)
	}
	if kafka.MaterialFlowControlTopic != "warehouse.material-flow-control.events" {
		t.Errorf("topic = %q", kafka.MaterialFlowControlTopic)
	}
}

// One case per held container; the same container twice touches it.
func TestMFCHandlers_ClarificationOpensOneCasePerContainer(t *testing.T) {
	w, handlers := mfcWorld(t)
	h := handlers[kafka.TypeContainerSentToClarification]
	ctx := context.Background()
	payload := `{"container_id":"TOTE-4","transport_order_id":"to-4","transport_request_id":"task-4.1","reason":"MISMATCH",` +
		`"scanned_container_id":"TOTE-9","detected_at_location":"WH1-AUTO-ASRS-ASRS1-01-00-OUT1","sent_at":"2026-11-20T08:00:00Z"}`
	for _, id := range []string{"c-1", "c-2", "c-1"} {
		if err := h(ctx, producerEvent(t, id, mfcSource, kafka.TypeContainerSentToClarification, "TOTE-4", payload)); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
	}
	c := findCase(t, w, kafka.TypeContainerSentToClarification, "TOTE-4", "")
	if c.Occurrence() != 2 {
		t.Fatalf("occurrence = %d, want 2 (touch on a new id, nothing on a replay)", c.Occurrence())
	}
	if n := openCaseCount(t, w); n != 1 {
		t.Fatalf("open cases = %d, want 1", n)
	}
	if !strings.Contains(string(c.SourcePayload()), `"detected_at_location"`) {
		t.Fatalf("frozen payload = %s", c.SourcePayload())
	}
}

// A clarification without a container id is poison, never a case.
func TestMFCHandlers_ClarificationWithoutContainerIsPoison(t *testing.T) {
	w, handlers := mfcWorld(t)
	err := handlers[kafka.TypeContainerSentToClarification](context.Background(),
		producerEvent(t, "c-9", mfcSource, kafka.TypeContainerSentToClarification, "x", `{"reason":"NO_READ"}`))
	if err == nil || openCaseCount(t, w) != 0 {
		t.Fatalf("err = %v, open = %d, want a refusal and no case", err, openCaseCount(t, w))
	}
}

// SUBSYSTEM_FAULT and TIMEOUT open one case per transport ORDER (a retry has
// a new request id and the same order does not exist twice).
func TestMFCHandlers_TransportFailedOpensForFaultAndTimeout(t *testing.T) {
	for _, reason := range []string{"SUBSYSTEM_FAULT", "TIMEOUT"} {
		t.Run(reason, func(t *testing.T) {
			w, handlers := mfcWorld(t)
			h := handlers[kafka.TypeTransportFailed]
			for _, id := range []string{"f-1", "f-2"} {
				if err := h(context.Background(), producerEvent(t, id, mfcSource, kafka.TypeTransportFailed, "to-2", transportFailed(reason))); err != nil {
					t.Fatal(err)
				}
			}
			c := findCase(t, w, kafka.TypeTransportFailed, "to-2", "")
			if c.Occurrence() != 2 || openCaseCount(t, w) != 1 {
				t.Fatalf("occurrence = %d open = %d, want 2 and 1", c.Occurrence(), openCaseCount(t, w))
			}
		})
	}
}

// CLARIFICATION (the clarification fact opens the case) and CANCELLED (a
// WES-requested cancel is no exception) open nothing and return nil.
func TestMFCHandlers_TransportFailedSkipsClarificationAndCancelled(t *testing.T) {
	for _, reason := range []string{"CLARIFICATION", "CANCELLED"} {
		t.Run(reason, func(t *testing.T) {
			w, handlers := mfcWorld(t)
			if err := handlers[kafka.TypeTransportFailed](context.Background(),
				producerEvent(t, "s-1", mfcSource, kafka.TypeTransportFailed, "to-2", transportFailed(reason))); err != nil {
				t.Fatalf("a skipped reason must return nil, got %v", err)
			}
			if n := openCaseCount(t, w); n != 0 {
				t.Fatalf("open cases = %d, want 0", n)
			}
		})
	}
}

// An unknown reason (a future enum value) is skipped, never an error loop.
func TestMFCHandlers_TransportFailedUnknownReasonIsSkipped(t *testing.T) {
	w, handlers := mfcWorld(t)
	if err := handlers[kafka.TypeTransportFailed](context.Background(),
		producerEvent(t, "s-2", mfcSource, kafka.TypeTransportFailed, "to-2", transportFailed("FUTURE_REASON"))); err != nil {
		t.Fatalf("unknown reason must be skipped, got %v", err)
	}
	if openCaseCount(t, w) != 0 {
		t.Fatal("an unknown reason opened a case")
	}
}

func TestMFCHandlers_TransportFailedWithoutOrderIsPoison(t *testing.T) {
	_, handlers := mfcWorld(t)
	err := handlers[kafka.TypeTransportFailed](context.Background(),
		producerEvent(t, "p-1", mfcSource, kafka.TypeTransportFailed, "x", `{"reason":"TIMEOUT","container_id":"TOTE-2"}`))
	if err == nil {
		t.Fatal("a handled reason without transport_order_id must be poison")
	}
}

// The consumer handles exactly the two declared types: any other MFC type
// is ignored (the contract is scoped to this consumer, never to the
// catalogue size).
func TestMFCHandlers_OnlyTheTwoDeclaredTypes(t *testing.T) {
	_, handlers := mfcWorld(t)
	if len(handlers) != 2 {
		t.Fatalf("handlers = %d, want 2", len(handlers))
	}
}
