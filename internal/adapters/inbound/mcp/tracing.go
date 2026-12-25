package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const tracerName = "github.com/claudioed/exception-management/internal/adapters/inbound/mcp"

// toolNames are the registered tools (TestEveryToolCallGetsASpan holds it
// equal to the surface). A span is never named after client-chosen text.
var toolNames = map[string]bool{
	"list_open_exceptions": true, "get_exception": true,
	"get_exception_policies": true, "get_sla_report": true,
}

// traceToolCalls starts one span per tools/call, including the calls the SDK
// refuses before a handler runs. It never records error text: an argument
// validation failure quotes the arguments.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		params, ok := req.GetParams().(*mcp.CallToolParamsRaw)
		if !ok {
			return next(ctx, method, req)
		}
		name := params.Name
		if !toolNames[name] {
			name = "unknown"
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name)
		defer span.End()
		span.SetAttributes(attribute.String("mcp.tool", name))

		result, err := next(ctx, method, req)
		if res, isCall := result.(*mcp.CallToolResult); err != nil || (isCall && res != nil && res.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return result, err
	}
}
