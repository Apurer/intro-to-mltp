package main

import (
	"context"
	"fmt"
	"log"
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
	"go.temporal.io/sdk/activity"
	tmpopentelemetry "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"go.temporal.io/sdk/client"
	workerlog "go.temporal.io/sdk/log"
)

// TraceInfo holds trace identifiers for logging
type TraceInfo struct {
	TraceID string
	SpanID  string
}

// ExtractTraceInfo extracts trace information from different context types
func ExtractTraceInfo(ctx context.Context) TraceInfo {
	// Try to get OpenTelemetry span first (works in activities and regular Go code)
	if span := trace.SpanFromContext(ctx); span.SpanContext().IsValid() {
		spanContext := span.SpanContext()
		return TraceInfo{
			TraceID: spanContext.TraceID().String(),
			SpanID:  spanContext.SpanID().String(),
		}
	}

	// For contexts without valid spans, return empty
	return TraceInfo{
		TraceID: "",
		SpanID:  "",
	}
}

// ExtractWorkflowTraceInfo extracts trace info from Temporal workflow context
func ExtractWorkflowTraceInfo(ctx workflow.Context) TraceInfo {
	workflowInfo := workflow.GetInfo(ctx)
	return TraceInfo{
		TraceID: workflowInfo.WorkflowExecution.ID,    // Using WorkflowID as TraceID
		SpanID:  workflowInfo.WorkflowExecution.RunID, // Using RunID as SpanID
	}
}

func main() {
	ctx := context.Background()

	res := newResource()

	// --- Initialize OpenTelemetry logging ---
	logProvider, err := initOTELLogging(ctx, res)
	if err != nil {
		panic(fmt.Errorf("failed to init OTEL logging: %w", err))
	}
	defer func() {
		_ = logProvider.Shutdown(ctx)
	}()

	traceProvider, err := initOTELTracing(ctx, res)
	if err != nil {
		panic(fmt.Errorf("failed to init OTEL tracing: %w", err))
	}
	defer func() {
		_ = traceProvider.Shutdown(ctx)
	}()

	// --- Run the main application logic ---
	runApp(ctx)
}

// initOTELLogging sets up and globally registers the OTEL log pipeline.
func initOTELLogging(ctx context.Context, res *resource.Resource) (*sdklog.LoggerProvider, error) {
	// Create OTLP HTTP exporter (insecure)
	exporter, err := otlploghttp.New(ctx,
		otlploghttp.WithInsecure(), // no TLS
		otlploghttp.WithEndpoint("localhost:4318"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create OTLP exporter: %w", err)
	}

	// Create a logger provider with resource info
	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
	)

	// Register globally
	global.SetLoggerProvider(provider)

	return provider, nil
}

// initOTELTracing sets up the OTEL trace pipeline and registers it globally.
func initOTELTracing(ctx context.Context, res *resource.Resource) (*sdktrace.TracerProvider, error) {
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithInsecure(),
		otlptracehttp.WithEndpoint("localhost:4318"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create OTLP trace exporter: %w", err)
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

	return provider, nil
}

func newResource() *resource.Resource {
	return resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName("temporal-client"),
		semconv.ServiceVersion("1.0.0"),
		semconv.DeploymentEnvironment("development"),
	)
}

// runApp creates the Temporal client and emits logs.
func runApp(ctx context.Context) {
	// Retrieve the global provider explicitly
	provider := global.GetLoggerProvider()

	// Create a slog.Logger backed by OTEL
	otelSlog := otelslog.NewLogger(
		"example/temporal",
		otelslog.WithLoggerProvider(provider),
	)

	// Log to both stdout and OTEL
	logger := slog.New(otelSlog.Handler())

	// Temporal StructuredLogger adapter
	temporalLogger := workerlog.NewStructuredLogger(logger)

	tracingInterceptor, err := tmpopentelemetry.NewTracingInterceptor(tmpopentelemetry.TracerOptions{})
	if err != nil {
		logger.Error("Failed to create tracing interceptor", "Error", err)
		return
	}

	// Create your own span for the client setup/execution
	tracer := otel.Tracer("temporal-client")
	ctx, clientSpan := tracer.Start(ctx, "temporal_workflow_execution")
	defer clientSpan.End()

	// Now get the trace ID from the active span
	spanContext := clientSpan.SpanContext()
	traceID := spanContext.TraceID().String()

	logger.Info("Starting Temporal workflow execution",
		"TraceID", traceID,
		"SpanID", spanContext.SpanID().String(),
	)

	// --- Connect to Temporal ---
	c, err := client.Dial(client.Options{
		HostPort:  "127.0.0.1:7233",
		Namespace: "default",
		Interceptors: []interceptor.ClientInterceptor{
			tracingInterceptor,
		},
		Logger: temporalLogger,
	})
	if err != nil {
		panic(fmt.Errorf("unable to create Temporal client: %w", err))
	}
	defer c.Close()

	w := worker.New(c, "greetings", worker.Options{})

	w.RegisterWorkflow(GreetingSample)
	activities := &Activities{Name: "Temporal", Greeting: "Hello"}
	w.RegisterActivity(activities)

	// Start worker in a separate goroutine so it doesn't block
	go func() {
		err := w.Run(worker.InterruptCh())
		if err != nil {
			log.Fatalln("Unable to start worker", err)
		}
	}()

	// Give the worker a moment to start up
	time.Sleep(1 * time.Second)

	// Emit logs
	logger.Info("Temporal client started",
		"TraceID", traceID,
		"SpanID", spanContext.SpanID().String(),
	)

	workflowOptions := client.StartWorkflowOptions{
		ID:        traceID,
		TaskQueue: "greetings",
	}

	we, err := c.ExecuteWorkflow(ctx, workflowOptions, GreetingSample)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}
	log.Println("Started workflow", "WorkflowID", we.GetID(), "RunID", we.GetRunID())

	// Synchronously wait for the workflow completion.
	var result string
	err = we.Get(ctx, &result)
	if err != nil {
		log.Fatalln("Unable get workflow result", err)
	}
	log.Println("Workflow result:", result)
}

type Activities struct {
	Name     string
	Greeting string
}

// GetGreeting Activity.
func (a *Activities) GetGreeting(ctx context.Context) (string, error) {
	logger := activity.GetLogger(ctx)
	otelSpan := trace.SpanFromContext(ctx)

	// Add trace event
	otelSpan.AddEvent("GetGreeting Activity called")

	// Use helper function to extract trace info
	traceInfo := ExtractTraceInfo(ctx)

	// Log with explicit trace context (though OTEL bridge adds this automatically)
	logger.Info("Activity starting",
		"greeting", a.Greeting,
		"TraceID", traceInfo.TraceID, // This shows the trace ID
		"SpanID", traceInfo.SpanID, // This shows the span ID
	)

	// Regular log - OTEL automatically adds trace context to this too
	logger.Info("Processing greeting",
		"greeting", a.Greeting,
		"TraceID", traceInfo.TraceID,
		"SpanID", traceInfo.SpanID,
	)

	return a.Greeting, nil
}

// @@@SNIPEND

// GetName Activity.
func (a *Activities) GetName(ctx context.Context) (string, error) {
	logger := activity.GetLogger(ctx)

	// Get the OpenTelemetry span from context (thanks to tracing interceptor)
	otelSpan := trace.SpanFromContext(ctx)
	otelSpan.AddEvent("GetName Activity started")
	otelSpan.SetAttributes(
		attribute.String("activity.name", a.Name),
		attribute.String("activity.type", "name_retrieval"),
	)

	traceInfo := ExtractTraceInfo(ctx)

	logger.Info("Activity",
		"name", a.Name,
		"TraceID", traceInfo.TraceID,
		"SpanID", traceInfo.SpanID,
	)

	// Add completion event
	otelSpan.AddEvent("GetName Activity completed", trace.WithAttributes(
		attribute.String("result.name", a.Name),
	))

	return a.Name, nil
}

// SayGreeting Activity.
func (a *Activities) SayGreeting(ctx context.Context, greeting string, name string) (string, error) {
	logger := activity.GetLogger(ctx)

	// Get the OpenTelemetry span from context (thanks to tracing interceptor)
	otelSpan := trace.SpanFromContext(ctx)

	// Add detailed activity tracking
	otelSpan.AddEvent("SayGreeting Activity started", trace.WithAttributes(
		attribute.String("input.greeting", greeting),
		attribute.String("input.name", name),
	))

	// Set span attributes for better observability
	otelSpan.SetAttributes(
		attribute.String("activity.operation", "format_greeting"),
		attribute.Int("input.greeting.length", len(greeting)),
		attribute.Int("input.name.length", len(name)),
	)

	traceInfo := ExtractTraceInfo(ctx)

	logger.Info("Saying greeting",
		"greeting", greeting,
		"name", name,
		"TraceID", traceInfo.TraceID,
		"SpanID", traceInfo.SpanID,
	)

	// Simulate some processing time and add intermediate events
	otelSpan.AddEvent("Processing greeting format")
	result := fmt.Sprintf("Greeting: %s %s!\n", greeting, name)

	// Add completion event with result metadata
	otelSpan.AddEvent("SayGreeting Activity completed", trace.WithAttributes(
		attribute.String("output.result", result),
		attribute.Int("output.length", len(result)),
		attribute.Bool("processing.success", true),
	))

	return result, nil
}

func GreetingSample(ctx workflow.Context) (string, error) {
	logger := workflow.GetLogger(ctx)

	// Use helper function to extract workflow trace info
	traceInfo := ExtractWorkflowTraceInfo(ctx)
	// workflowInfo := workflow.GetInfo(ctx)

	logger.Info("Workflow started",
		"TraceID", traceInfo.TraceID,
		// "run_id", traceInfo.SpanID,
		// "workflow_type", workflowInfo.WorkflowType.Name,
	)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	// @@@SNIPSTART samples-go-dependency-sharing-workflow
	var a *Activities // use a nil struct pointer to call activities that are part of a structure

	var greetResult string
	err := workflow.ExecuteActivity(ctx, a.GetGreeting).Get(ctx, &greetResult)
	if err != nil {
		logger.Error("Get greeting failed.", "Error", err)
		return "", err
	}
	// @@@SNIPEND

	// Get Name.
	var nameResult string
	err = workflow.ExecuteActivity(ctx, a.GetName).Get(ctx, &nameResult)
	if err != nil {
		logger.Error("Get name failed.", "Error", err)
		return "", err
	}

	// Say Greeting.
	var sayResult string
	err = workflow.ExecuteActivity(ctx, a.SayGreeting, greetResult, nameResult).Get(ctx, &sayResult)
	if err != nil {
		logger.Error("Marshalling failed with error.", "Error", err)
		return "", err
	}

	logger.Info("GreetingSample completed.",
		"Result", sayResult,
		"TraceID", traceInfo.TraceID,
	)
	return sayResult, nil
}
