//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/exception-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/exception-management/internal/application/outbox"
	"github.com/claudioed/exception-management/internal/domain/exceptioncase"
	"github.com/claudioed/exception-management/internal/testing/pgtest"
)

// The trace context of the writer rides in the outbox payload and comes back
// on the claimed row, and the pool traces its queries under the caller's span.
func TestOutboxRowCarriesTheTraceAndQueriesAreTraced(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	// NewPool is built after the recorder: otelpgx binds the provider then.
	pool, err := postgres.NewPool(context.Background(), pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	ctx, parent := tp.Tracer("test").Start(context.Background(), "parent")
	event := exceptioncase.ExceptionEscalated{SLADueAt: time.Now().UTC()}
	if err := postgres.NewOutboxPublisher(pool).PublishCaseEvents(ctx, event); err != nil {
		t.Fatal(err)
	}
	parent.End()

	var traceID string
	if _, err := postgres.NewOutboxStore(pool).Drain(context.Background(), 10, 0, func(_ context.Context, row outbox.Row) error {
		traceID = row.Fact.Trace["traceparent"]
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := "00-" + parent.SpanContext().TraceID().String() + "-" + parent.SpanContext().SpanID().String() + "-01"
	if traceID != want {
		t.Errorf("stored traceparent = %q, want %q", traceID, want)
	}

	for _, span := range rec.Ended() {
		if span.InstrumentationScope().Name == "github.com/exaring/otelpgx" &&
			span.Parent().SpanID() == parent.SpanContext().SpanID() {
			return
		}
	}
	t.Error("no otelpgx span under the caller's span")
}
