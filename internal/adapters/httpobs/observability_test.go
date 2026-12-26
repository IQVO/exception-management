package httpobs

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestUseObservabilityExcludesProbes(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	var logs bytes.Buffer
	r := chi.NewRouter()
	UseObservability(r, r, "svc", slog.New(slog.NewJSONHandler(&logs, nil)), middleware.Recoverer)
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	r.Get("/healthz", ok)
	r.Get("/readyz", ok)
	r.Get("/things", ok)
	get := func(path string) {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	get("/healthz")
	get("/readyz")
	if n := len(rec.Ended()); n != 0 || logs.Len() != 0 {
		t.Fatalf("probes recorded %d spans and logged %q, want neither", n, logs.String())
	}
	get("/things")
	if n := len(rec.Ended()); n != 1 || logs.Len() == 0 {
		t.Fatalf("spans = %d, log = %q, want one of each", n, logs.String())
	}
}
