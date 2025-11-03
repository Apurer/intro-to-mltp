package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"go.opentelemetry.io/otel/trace"
)

func main() {
	ctx := context.Background()

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName("trace-logs-demo"),
		semconv.ServiceVersion("1.0.0"),
	)

	// Initialize tracing
	traceProvider := initTracing(ctx, res)
	defer traceProvider.Shutdown(ctx)

	// Initialize logging
	logProvider := initLogging(ctx, res)
	defer logProvider.Shutdown(ctx)

	// Create logger
	otelSlog := otelslog.NewLogger("demo", otelslog.WithLoggerProvider(logProvider))
	logger := slog.New(otelSlog.Handler())

	// Create tracer
	tracer := otel.Tracer("demo-tracer")

	// Demonstrate logs attached to traces
	demoTraceWithLogs(ctx, tracer, logger)
}

func initTracing(ctx context.Context, res *resource.Resource) *sdktrace.TracerProvider {
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithInsecure(),
		otlptracehttp.WithEndpoint("localhost:4318"),
	)
	if err != nil {
		panic(err)
	}

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return provider
}

func initLogging(ctx context.Context, res *resource.Resource) *sdklog.LoggerProvider {
	exporter, err := otlploghttp.New(ctx,
		otlploghttp.WithInsecure(),
		otlploghttp.WithEndpoint("localhost:4318"),
	)
	if err != nil {
		panic(err)
	}

	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
	)

	global.SetLoggerProvider(provider)
	return provider
}

func demoTraceWithLogs(ctx context.Context, tracer trace.Tracer, logger *slog.Logger) {
	// Start a parent span
	ctx, span := tracer.Start(ctx, "demo_operation")
	defer span.End()

	// Method 1: Add logs as span events
	span.AddEvent("operation.started", trace.WithAttributes(
		attribute.String("log.level", "INFO"),
		attribute.String("log.message", "Starting demo operation"),
		attribute.String("operation.type", "demo"),
	))

	// Method 2: Log with trace context (correlation)
	logger.InfoContext(ctx, "Operation started",
		slog.String("operation", "demo"),
		slog.String("status", "started"))

	// Simulate some work with child spans
	for i := 0; i < 3; i++ {
		func(stepNum int) {
			ctx, childSpan := tracer.Start(ctx, fmt.Sprintf("step_%d", stepNum))
			defer childSpan.End()

			// Add span event for this step
			childSpan.AddEvent("step.processing", trace.WithAttributes(
				attribute.Int("step.number", stepNum),
				attribute.String("log.level", "INFO"),
				attribute.String("log.message", fmt.Sprintf("Processing step %d", stepNum)),
			))

			// Also log it normally (will be correlated via trace context)
			logger.InfoContext(ctx, "Processing step",
				slog.Int("step", stepNum),
				slog.String("status", "processing"))

			// Simulate work
			time.Sleep(100 * time.Millisecond)

			// Log completion
			childSpan.AddEvent("step.completed", trace.WithAttributes(
				attribute.Int("step.number", stepNum),
				attribute.String("log.level", "INFO"),
				attribute.String("log.message", fmt.Sprintf("Step %d completed", stepNum)),
			))

			logger.InfoContext(ctx, "Step completed",
				slog.Int("step", stepNum),
				slog.String("status", "completed"))

		}(i)
	}

	// Final span event
	span.AddEvent("operation.completed", trace.WithAttributes(
		attribute.String("log.level", "INFO"),
		attribute.String("log.message", "Demo operation completed successfully"),
		attribute.String("operation.result", "success"),
	))

	logger.InfoContext(ctx, "Operation completed successfully",
		slog.String("operation", "demo"),
		slog.String("status", "completed"),
		slog.String("result", "success"))

	fmt.Println("Demo completed! Check Grafana for correlated logs and traces.")
	fmt.Println("- Traces will show span events as log entries")
	fmt.Println("- Logs will include trace_id and span_id for correlation")
	fmt.Println("- Visit http://localhost:3000 to explore the data")
}
