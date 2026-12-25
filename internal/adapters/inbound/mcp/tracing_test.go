package mcp

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestEveryToolCallGetsASpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	ctx := context.Background()
	serverT, clientT := mcp.NewInMemoryTransports()
	if _, err := NewServer(Deps{}).Connect(ctx, serverT, nil); err != nil {
		t.Fatal(err)
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "1"}, nil).Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()

	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Tools) != len(toolNames) {
		t.Fatalf("toolNames has %d entries, the surface %d", len(toolNames), len(listed.Tools))
	}
	for _, tool := range listed.Tools {
		if !toolNames[tool.Name] {
			t.Errorf("tool %s is missing from toolNames", tool.Name)
		}
	}

	const secret = "jane.doe"
	// An empty case id is refused by the handler; an unknown tool by the SDK.
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: "get_exception", Arguments: map[string]any{"case_id": ""}})
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: secret})

	spans := rec.Ended()
	if len(spans) != 2 || spans[0].Name() != "mcp.tool get_exception" || spans[1].Name() != "mcp.tool unknown" {
		t.Fatalf("spans = %v", spans)
	}
	for _, span := range spans {
		if span.Status().Code != codes.Error {
			t.Errorf("%s status = %v, want Error", span.Name(), span.Status())
		}
		if text := fmt.Sprintf("%v %v %v", span.Attributes(), span.Events(), span.Status()); strings.Contains(text, secret) {
			t.Errorf("span leaks client text: %s", text)
		}
	}
}
