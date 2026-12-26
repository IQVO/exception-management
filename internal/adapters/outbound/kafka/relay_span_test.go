package kafka_test

import (
	"context"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	outboundkafka "github.com/claudioed/exception-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/exception-management/internal/application/outbox"
)

type spanWriter struct{ sent []kafkago.Message }

func (w *spanWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	w.sent = append(w.sent, msgs...)
	return nil
}

func TestRelayStartsOneProducerSpanPerMessageOnTheStoredTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	row := outbox.Row{ID: 1, RawPayload: []byte(`{}`), Fact: outbox.Fact{
		AggregateID: "case-1", // no event name: dead-lettered raw
		Trace:       map[string]string{"traceparent": "00-" + traceID + "-00f067aa0ba902b7-01"},
	}}
	writer := &spanWriter{}
	if err := outboundkafka.NewRelaySinkWithWriter(writer).Handle(context.Background(), row); err != nil {
		t.Fatal(err)
	}

	spans := rec.Ended()
	if len(spans) != len(writer.sent) || len(spans) != 1 {
		t.Fatalf("spans = %d, messages = %d", len(spans), len(writer.sent))
	}
	want := "00-" + traceID + "-" + spans[0].SpanContext().SpanID().String() + "-01"
	var got []string
	for _, h := range writer.sent[0].Headers {
		if h.Key == "traceparent" {
			got = append(got, string(h.Value))
		}
	}
	if strings.Join(got, ",") != want {
		t.Errorf("traceparent = %v, want %s", got, want)
	}
}
