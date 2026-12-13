package kafka_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/domain/shared"
)

// TestInventoryExceptionsHandlers_KeyOnBinAndStockUnit: a discrepancy keys
// on the bin, an unlocated item on the stock unit; no site in either v1
// payload.
func TestInventoryExceptionsHandlers_KeyOnBinAndStockUnit(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeDiscrepancyDetected, kafka.TypeItemUnlocated)
	handlers := kafka.InventoryExceptionsHandlers(w.consume, slog.Default())
	ctx := context.Background()

	discrepancy := producerEvent(t, "e-disc", "/warehouse/inventory-storage",
		kafka.TypeDiscrepancyDetected, "A-12-3", `{"bin_id":"A-12-3","counted":47,"system":50}`)
	if err := handlers[kafka.TypeDiscrepancyDetected](ctx, discrepancy); err != nil {
		t.Fatalf("DiscrepancyDetected: %v", err)
	}
	openCase(t, w, kafka.TypeDiscrepancyDetected, "A-12-3", "")

	unlocated := producerEvent(t, "e-unl", "/warehouse/inventory-storage",
		kafka.TypeItemUnlocated, "su-7781",
		`{"stock_unit_id":"su-7781","sku":"SKU-1001","bin_id":"A-12-3","quantity":3}`)
	if err := handlers[kafka.TypeItemUnlocated](ctx, unlocated); err != nil {
		t.Fatalf("ItemUnlocated: %v", err)
	}
	openCase(t, w, kafka.TypeItemUnlocated, "su-7781", "")
}

// TestInventoryExceptionsHandlers_StagedHoldShortfallKeysOnTheReceiptLine:
// a shortfall keys on the held receipt line (receipt id and line number),
// never on the SKU subject, so two lines of one SKU own two cases and a
// repeated shortfall of the same line touches the open one.
func TestInventoryExceptionsHandlers_StagedHoldShortfallKeysOnTheReceiptLine(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeStagedHoldShortfall)
	handlers := kafka.InventoryExceptionsHandlers(w.consume, slog.Default())
	ctx := context.Background()
	payload := func(line int) string {
		return `{"sku":"SKU-1","reason":"SUSPECT","receipt_id":"R-1","asn_number":"ASN-1","line_no":` +
			strconv.Itoa(line) + `,"requested_quantity":5,"moved_quantity":2,"shortfall_quantity":3,"at":"2026-08-21T22:00:00Z"}`
	}
	for i, line := range []int{2, 3, 2} {
		e := producerEvent(t, "e-short-"+strconv.Itoa(i), "/warehouse/inventory-storage",
			kafka.TypeStagedHoldShortfall, "SKU-1", payload(line))
		if err := handlers[kafka.TypeStagedHoldShortfall](ctx, e); err != nil {
			t.Fatalf("StagedHoldShortfall line %d: %v", line, err)
		}
	}
	if got := shortfallCase(t, w, "R-1/2").Occurrence(); got != 2 {
		t.Errorf("line 2 occurrence = %d, want 2", got)
	}
	if got := openCase(t, w, kafka.TypeStagedHoldShortfall, "R-1/3", "").Occurrence(); got != 1 {
		t.Errorf("line 3 occurrence = %d, want 1", got)
	}
}

// TestInventoryExceptionsHandlers_StagedHoldShortfallWithoutLineIsPoison:
// a shortfall that names no receipt or no positive line number cannot be
// keyed: it is dead-lettered and opens nothing.
func TestInventoryExceptionsHandlers_StagedHoldShortfallWithoutLineIsPoison(t *testing.T) {
	w := newConsumeWorld(t, kafka.TypeStagedHoldShortfall)
	c := &kafka.Consumer{
		Name: "inventory exceptions consumer", Topic: kafka.InventoryTopic,
		Handlers: kafka.InventoryExceptionsHandlers(w.consume, slog.Default()), Logger: slog.Default(), DLQ: &recordingDLQ{},
	}
	for name, data := range map[string]string{
		"no receipt": `{"sku":"SKU-1","receipt_id":"","line_no":2}`,
		"zero line":  `{"sku":"SKU-1","receipt_id":"R-1","line_no":0}`,
		"no line":    `{"sku":"SKU-1","receipt_id":"R-1"}`,
	} {
		e := producerEvent(t, "e-"+name, "/warehouse/inventory-storage", kafka.TypeStagedHoldShortfall, "SKU-1", data)
		if err := c.HandleMessage(context.Background(), encode(t, e)); err == nil {
			t.Errorf("%s: a shortfall with no receipt line must be returned to the run loop for the dead letter", name)
		}
	}
	if n := openCaseCount(t, w); n != 0 {
		t.Errorf("open cases = %d, want 0", n)
	}
}

// shortfallCase fetches the case of a receipt line's shortfall without
// openCase's first-occurrence assertions.
func shortfallCase(t *testing.T, w *consumeWorld, line string) *exceptioncase.Case {
	t.Helper()
	key, err := shared.NewDedupKey(kafka.TypeStagedHoldShortfall, line, "")
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.cases.FindOpenByDedupKey(context.Background(), key)
	if err != nil {
		t.Fatalf("no case for shortfall line %s: %v", line, err)
	}
	return c
}
