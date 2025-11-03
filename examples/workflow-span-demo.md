# Temporal Workflow Span Instrumentation Demo

## Overview

The `GreetingSample` workflow now includes comprehensive OpenTelemetry span instrumentation that creates custom spans and events at the workflow level.

## Key Features

### 1. Custom Workflow Span Creation

```go
tracer := otel.Tracer("greeting-workflow")
_, span := tracer.Start(context.Background(), "greeting-workflow-processing",
    trace.WithAttributes(
        attribute.String("workflow.type", "greeting"),
        attribute.String("workflow.version", "v1"),
    ),
)
defer span.End()
```

### 2. Workflow Lifecycle Events

The workflow adds span events at key points:

- **Workflow Start**: `workflow.started` with timestamp
- **Activity Lifecycle**: For each activity (GetGreeting, GetName, SayGreeting):
  - `activity.{name}.starting` - Before execution
  - `activity.{name}.completed` - After success with result
  - `activity.{name}.failed` - On error with error details
- **Workflow Completion**: `workflow.completed` with final result

### 3. Error Recording

```go
if err != nil {
    span.RecordError(err)
    span.AddEvent("activity.get_greeting.failed", trace.WithAttributes(
        attribute.String("error", err.Error()),
    ))
    return "", err
}
```

### 4. Log-Trace Correlation

```go
// Create structured logger that includes trace info in logs
otelHandler := otelslog.NewHandler("greeting-workflow")
slogger := slog.New(otelHandler)
slogger.InfoContext(logCtx, "GreetingSample workflow completed", 
    "result", sayResult,
    "span_id", span.SpanContext().SpanID().String(),
    "trace_id", span.SpanContext().TraceID().String(),
)
```

## Temporal Integration Notes

### Deterministic Execution

The span instrumentation respects Temporal's deterministic execution requirements:
- Uses `context.Background()` for span creation (not workflow context)
- Doesn't rely on external state or non-deterministic operations
- All span operations are side effects that don't affect workflow logic

### Existing Tracing Integration

- Temporal's OpenTelemetry interceptor (`tmpopentelemetry.NewTracingInterceptor`) automatically creates spans for workflows and activities
- Our custom spans are **additional** instrumentation that provides more granular visibility
- The spans will appear as child spans in the trace hierarchy

## Viewing Traces

1. Open Grafana at http://localhost:3000
2. Navigate to "Explore" → Select "Tempo" datasource
3. Search for traces with service name "temporal-sample"
4. Look for traces containing spans with:
   - Operation name: `greeting-workflow-processing`
   - Events: `workflow.started`, `activity.*.starting`, `activity.*.completed`, `workflow.completed`

## Event Attributes

Each event includes contextual attributes:

- **workflow.started**: `workflow.started_at` timestamp
- **activity.starting**: `activity.name`
- **activity.completed**: `result` with activity output
- **activity.failed**: `error` with error message
- **workflow.completed**: `workflow.status`, `final_output`

This provides rich observability into workflow execution flow and performance characteristics.