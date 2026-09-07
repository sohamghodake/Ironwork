// Package tracing wires OpenTelemetry distributed tracing: an OTLP/gRPC
// exporter to the collector plus a W3C trace-context propagator. With the
// gRPC and HTTP instrumentation in internal/grpcx and the gateway, a job
// submission produces one trace that spans the gateway and the scheduler it
// routes to. An empty endpoint disables tracing (a no-op provider).
package tracing

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Shutdown flushes and stops the tracer provider.
type Shutdown func(context.Context) error

// Init installs a global tracer provider exporting to the OTLP endpoint
// (host:port, plaintext — the collector is an internal telemetry sink). An
// empty endpoint installs a no-op provider so callers need no special-casing.
func Init(ctx context.Context, service, endpoint string, log zerolog.Logger) (Shutdown, error) {
	// Always install the W3C propagator so trace context flows across
	// services even before an exporter is configured.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	if endpoint == "" {
		log.Info().Msg("tracing disabled (no OTLP endpoint)")
		return func(context.Context) error { return nil }, nil
	}

	exp, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("tracing: create OTLP exporter: %w", err)
	}

	res, err := resource.New(ctx, resource.WithAttributes(semconv.ServiceName(service)))
	if err != nil {
		return nil, fmt.Errorf("tracing: build resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp, sdktrace.WithBatchTimeout(2*time.Second)),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	log.Info().Str("otlp_endpoint", endpoint).Msg("tracing enabled")
	return tp.Shutdown, nil
}
