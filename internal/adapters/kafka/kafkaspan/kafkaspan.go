// Package kafkaspan holds the consumer and producer spans of the Kafka
// messages this service handles or publishes, and the W3C trace-context
// carriage between them.
package kafkaspan

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/exception-management/internal/application/errdesc"
)

const tracerName = "github.com/claudioed/exception-management/internal/adapters/kafka/kafkaspan"

// traceParent is the W3C header naming the remote parent.
const traceParent = "traceparent"

// w3c carries only traceparent/tracestate: baggage is caller-chosen text and
// is neither persisted in the outbox nor copied onto messages.
var w3c = propagation.TraceContext{}

// Carrier is the trace context of ctx as a plain map, nil when there is none.
func Carrier(ctx context.Context) map[string]string {
	carrier := propagation.MapCarrier{}
	w3c.Inject(ctx, carrier)
	if carrier[traceParent] == "" {
		return nil
	}
	return carrier
}

// WithParent returns ctx parented on a stored carrier.
func WithParent(ctx context.Context, carrier map[string]string) context.Context {
	return w3c.Extract(ctx, propagation.MapCarrier(carrier))
}

// Consume starts the "kafka.consume <topic>" span of one handling attempt,
// parented on the producer context in the message headers.
func Consume(ctx context.Context, msg kafkago.Message) (context.Context, trace.Span) {
	carrier := map[string]string{}
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	return start(WithParent(ctx, carrier), "kafka.consume", msg.Topic, "process", trace.SpanKindConsumer)
}

// Publish starts the "kafka.publish <topic>" span of one published message.
func Publish(ctx context.Context, topic string) (context.Context, trace.Span) {
	return start(ctx, "kafka.publish", topic, "publish", trace.SpanKindProducer)
}

// End records err on span, when there is one, and ends it. A database error
// is recorded as its SQLSTATE only.
func End(span trace.Span, err error) {
	if err != nil {
		text := errdesc.Describe(err)
		span.AddEvent("exception", trace.WithAttributes(semconv.ExceptionMessage(text)))
		span.SetStatus(codes.Error, text)
	}
	span.End()
}

func start(ctx context.Context, name, topic, operation string, kind trace.SpanKind) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, name+" "+topic,
		trace.WithSpanKind(kind),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("kafka"),
			semconv.MessagingDestinationName(topic),
			semconv.MessagingOperationName(operation),
		),
	)
}
