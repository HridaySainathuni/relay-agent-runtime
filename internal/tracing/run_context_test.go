package tracing

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

// The exported helpers direct-store runners use must agree with the
// coordinator's identity rules: same derived trace ID, same root
// span ID, remote parent carrying both.
func TestRunContextCarriesRunIdentity(t *testing.T) {
	ctx := RunContext(context.Background(), "run-1", DeriveTraceID("run-1"))
	sc := trace.SpanContextFromContext(ctx)
	if sc.TraceID().String() != DeriveTraceID("run-1") {
		t.Fatalf("trace ID = %s, want derived %s", sc.TraceID(), DeriveTraceID("run-1"))
	}
	if sc.SpanID().String() != RootSpanID("run-1") {
		t.Fatalf("root span ID = %s, want %s", sc.SpanID(), RootSpanID("run-1"))
	}
	if !sc.IsRemote() || !sc.IsSampled() {
		t.Fatalf("root span context remote=%v sampled=%v, want both true",
			sc.IsRemote(), sc.IsSampled())
	}
	// A stored client-supplied trace ID is honored, not replaced by
	// the derived one.
	ctx = RunContext(context.Background(), "run-1", "0123456789abcdef0123456789abcdef")
	if got := trace.SpanContextFromContext(ctx).TraceID().String(); got != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("stored trace ID replaced: got %s", got)
	}
	// A malformed stored ID falls back to the derived ID.
	ctx = RunContext(context.Background(), "run-1", "not-a-trace-id")
	if got := trace.SpanContextFromContext(ctx).TraceID().String(); got != DeriveTraceID("run-1") {
		t.Fatalf("malformed trace ID: got %s, want derived %s", got, DeriveTraceID("run-1"))
	}
	if RootSpanID("run-1") == RootSpanID("run-2") {
		t.Fatal("different runs share a root span ID")
	}
}
