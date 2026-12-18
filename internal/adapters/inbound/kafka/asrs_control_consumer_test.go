package kafka_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/adapters/outbound/memory"
	"github.com/claudioed/exception-management/internal/application/usecases"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

func asrsWorld(t *testing.T) (*consumeWorld, map[string]kafka.HandlerFunc) {
	t.Helper()
	w := newConsumeWorld(t, kafka.TypeStoragePositionBlocked)
	closer := &usecases.AutoResolveOnClosingFact{Processed: memory.NewProcessedEvents(), Cases: w.cases, Events: w.events, Clock: memory.Clock{T: w.now}}
	return w, kafka.AsrsControlExceptionsHandlers(w.consume, closer, slog.Default())
}

func blockCase(t *testing.T, w *consumeWorld, block string) *exceptioncase.Case {
	t.Helper()
	key, err := shared.NewDedupKey(kafka.TypeStoragePositionBlocked, block, "")
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.cases.FindOpenByDedupKey(context.Background(), key)
	if err != nil {
		t.Fatalf("no case for block %s: %v", block, err)
	}
	return c
}

// A Blocked fact opens one case keyed on the block id; the matching
// Unblocked auto-resolves it.
func TestAsrsControlHandlers_BlockOpensAndUnblockResolves(t *testing.T) {
	w, handlers := asrsWorld(t)
	ctx := context.Background()
	blocked := producerEvent(t, "b-1", "/warehouse/asrs-control", kafka.TypeStoragePositionBlocked, "blk-7f21",
		`{"block_id":"blk-7f21","asrs_id":"ASRS1","storage_job_id":"sj-9c01","reason":"POSITION_OCCUPIED","blocked_at":"2026-11-20T08:08:00Z"}`)
	if err := handlers[kafka.TypeStoragePositionBlocked](ctx, blocked); err != nil {
		t.Fatal(err)
	}
	openCase(t, w, kafka.TypeStoragePositionBlocked, "blk-7f21", "")
	unblocked := producerEvent(t, "u-1", "/warehouse/asrs-control", kafka.TypeStoragePositionUnblocked, "blk-7f21",
		`{"block_id":"blk-7f21","asrs_id":"ASRS1","unblocked_at":"2026-11-20T09:00:00Z","unblocked_by":"operator-7"}`)
	if err := handlers[kafka.TypeStoragePositionUnblocked](ctx, unblocked); err != nil {
		t.Fatal(err)
	}
	if c := blockCase(t, w, "blk-7f21"); c.Status() != exceptioncase.StatusResolved {
		t.Fatalf("status = %s, want RESOLVED", c.Status())
	}
}

// An Unblocked with no case (it arrived before its Blocked, or the block
// predates this consumer) opens nothing and is logged at INFO, not WARN:
// it is not a failure.
func TestAsrsControlHandlers_UnblockWithoutCaseIsIgnoredAtInfo(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeStoragePositionBlocked)
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	closer := &usecases.AutoResolveOnClosingFact{Processed: memory.NewProcessedEvents(), Cases: w.cases, Events: w.events, Clock: memory.Clock{T: w.now}}
	handlers := kafka.AsrsControlExceptionsHandlers(w.consume, closer, logger)
	unblocked := producerEvent(t, "u-1", "/warehouse/asrs-control", kafka.TypeStoragePositionUnblocked, "blk-1",
		`{"block_id":"blk-1","asrs_id":"ASRS1","unblocked_at":"2026-11-20T09:00:00Z"}`)
	if err := handlers[kafka.TypeStoragePositionUnblocked](context.Background(), unblocked); err != nil {
		t.Fatalf("an Unblocked with no case must commit past: %v", err)
	}
	if n := openCaseCount(t, w); n != 0 {
		t.Fatalf("open cases = %d, want 0 (no phantom case)", n)
	}
	log := buf.String()
	if !strings.Contains(log, "level=INFO") || strings.Contains(log, "level=WARN") {
		t.Errorf("want one INFO line and no WARN, got %q", log)
	}
	// The Blocked arriving afterwards still opens its case.
	blocked := producerEvent(t, "b-1", "/warehouse/asrs-control", kafka.TypeStoragePositionBlocked, "blk-1",
		`{"block_id":"blk-1","asrs_id":"ASRS1","storage_job_id":"sj-1","reason":"POSITION_BLOCKED","blocked_at":"2026-11-20T08:00:00Z"}`)
	if err := handlers[kafka.TypeStoragePositionBlocked](context.Background(), blocked); err != nil {
		t.Fatal(err)
	}
	openCase(t, w, kafka.TypeStoragePositionBlocked, "blk-1", "")
}

// Either type without a block_id is poison: dead-lettered, nothing opened.
func TestAsrsControlHandlers_MissingBlockIDIsPoison(t *testing.T) {
	w, handlers := asrsWorld(t)
	c := &kafka.Consumer{Name: "asrs control exceptions consumer", Topic: kafka.AsrsControlTopic,
		Handlers: handlers, Logger: slog.Default(), DLQ: &recordingDLQ{}}
	for typ, data := range map[string]string{
		kafka.TypeStoragePositionBlocked:   `{"asrs_id":"ASRS1","storage_job_id":"sj-1","reason":"X","blocked_at":"2026-11-20T08:00:00Z"}`,
		kafka.TypeStoragePositionUnblocked: `{"asrs_id":"ASRS1","unblocked_at":"2026-11-20T09:00:00Z"}`,
	} {
		e := producerEvent(t, "p-"+typ, "/warehouse/asrs-control", typ, "blk-x", data)
		if err := c.HandleMessage(context.Background(), encode(t, e)); err == nil {
			t.Errorf("%s without block_id must be returned for the dead letter", typ)
		}
	}
	if n := openCaseCount(t, w); n != 0 {
		t.Errorf("open cases = %d, want 0", n)
	}
}
