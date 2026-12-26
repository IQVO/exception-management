package a2a

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestSkillSpansNeverCarryClientText(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	const secret = "jane.doe"
	for _, text := range []string{`{"skill":"` + secret + `"}`, secret} {
		msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
		answer(context.Background(), Deps{}, &a2asrv.ExecutorContext{Message: msg})
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	for _, span := range spans {
		got := fmt.Sprintf("%s %v %v", span.Name(), span.Attributes(), span.Status())
		if span.Name() != "a2a.skill unknown" || strings.Contains(got, secret) {
			t.Errorf("span = %s", got)
		}
	}
}
