package kafka

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestConsumerSpanJoinsTheProducerTraceAndRecordsTheFailure(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	msg := kafkago.Message{Topic: "t", Headers: []kafkago.Header{
		{Key: "traceparent", Value: []byte("00-" + traceID + "-00f067aa0ba902b7-01")},
	}}
	loop := &consumeLoop{handle: func(ctx context.Context, _ kafkago.Message) error {
		if !trace.SpanContextFromContext(ctx).IsValid() {
			t.Error("handler context carries no span")
		}
		return context.DeadlineExceeded
	}}
	if _, err := loop.attempt(context.Background(), msg); err == nil {
		t.Fatal("want the handler error")
	}

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "kafka.consume t" {
		t.Fatalf("spans = %v", spans)
	}
	if got := spans[0].SpanContext().TraceID().String(); got != traceID {
		t.Errorf("trace id = %s, want %s", got, traceID)
	}
	if spans[0].Status().Code != codes.Error {
		t.Errorf("status = %v, want Error", spans[0].Status())
	}
}

func TestDecodeFailuresNeverQuoteThePayload(t *testing.T) {
	const secret = "jane.doe"
	for _, data := range []string{
		`{"at":"` + secret + `"}`,
		`{"n":"` + secret + `"}`,
		`{"n":99999999999999999999}`,
		`{"name":` + secret,
	} {
		e := ce.New()
		e.SetType("com.warehouse.test")
		if err := e.SetData(ce.ApplicationJSON, []byte(data)); err != nil {
			t.Fatal(err)
		}
		type payload struct {
			At time.Time `json:"at"`
			N  int       `json:"n"`
		}
		_, err := decodeData[payload](e)
		if err == nil {
			t.Fatalf("%s decoded", data)
		}
		if text := fmt.Sprint(err); strings.Contains(text, secret) || strings.Contains(text, "999999") {
			t.Errorf("error quotes the payload: %s", text)
		}
	}
}
