package demo

import (
	"context"
	"errors"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"
)

// newInMemoryProvider returns a tracer provider backed by the
// OpenTelemetry in-memory exporter, exporting each span as it ends
// the way a synchronous processor in a real process would.
func newInMemoryProvider() (*tracetest.InMemoryExporter, *sdktrace.TracerProvider) {
	exporter := tracetest.NewInMemoryExporter()
	provider := tracing.NewProvider(
		sdktrace.NewSimpleSpanProcessor(exporter), nil,
	)
	return exporter, provider
}

func spansNamed(spans tracetest.SpanStubs, name string) tracetest.SpanStubs {
	var out tracetest.SpanStubs
	for _, span := range spans {
		if span.Name == name {
			out = append(out, span)
		}
	}
	return out
}

func spanBoolAttr(t *testing.T, span tracetest.SpanStub, key string) bool {
	t.Helper()
	for _, kv := range span.Attributes {
		if string(kv.Key) == key {
			return kv.Value.AsBool()
		}
	}
	t.Fatalf("span %s has no %s attribute (attributes: %v)", span.Name, key, span.Attributes)
	return false
}

func requireOneTrace(t *testing.T, spans tracetest.SpanStubs, traceID string) {
	t.Helper()
	if len(spans) == 0 {
		t.Fatal("no spans exported")
	}
	for _, span := range spans {
		if got := span.SpanContext.TraceID().String(); got != traceID {
			t.Fatalf("span %s trace ID = %s, want %s (one trace per run)",
				span.Name, got, traceID)
		}
		if got := span.Parent.TraceID().String(); got != traceID {
			t.Fatalf("span %s parent trace ID = %s, want %s", span.Name, got, traceID)
		}
	}
}

// The headline property: crash mid-run, resume in a new process
// lifetime with a fresh exporter, and every span from both
// lifetimes carries the same trace ID, because the ID is read back
// from RUN_STARTED instead of generated again.
func TestTraceIDSurvivesCrashAndResume(t *testing.T) {
	h := newHarness(t)

	exporter1, provider1 := newInMemoryProvider()
	opts := baseOptions()
	opts.CrashAfterStep = 12
	opts.TracerProvider = provider1
	first, err := Run(h.store, h.llm, h.email, opts)
	if !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("first lifetime err = %v, want ErrSimulatedCrash", err)
	}
	// Read spans before Shutdown: the in-memory exporter's
	// Shutdown clears what it holds. Synchronous export means the
	// spans are already here.
	spans1 := exporter1.GetSpans()
	if err := provider1.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	requireOneTrace(t, spans1, first.TraceID)
	if got := len(spansNamed(spans1, "relay.step")); got != 13 {
		t.Fatalf("first lifetime step spans = %d, want 13 (steps 0-12)", got)
	}
	if got := len(spansNamed(spans1, "relay.llm")); got != 6 {
		t.Fatalf("first lifetime LLM spans = %d, want 6", got)
	}
	if got := len(spansNamed(spans1, "relay.tool")); got != 0 {
		t.Fatalf("first lifetime tool spans = %d, want 0", got)
	}

	h.crashAndReopen()

	exporter2, provider2 := newInMemoryProvider()
	opts = baseOptions()
	opts.TracerProvider = provider2
	second, err := Run(h.store, h.llm, h.email, opts)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	spans2 := exporter2.GetSpans()
	if err := provider2.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if second.TraceID != first.TraceID {
		t.Fatalf("trace ID changed across restart: %s then %s", first.TraceID, second.TraceID)
	}
	requireOneTrace(t, spans2, first.TraceID)

	// The resume lifetime spans every step: the 13 journaled steps
	// as replays, the rest as executions, with an LLM child span
	// per LLM step and one tool child span for send_email.
	stepSpans := spansNamed(spans2, "relay.step")
	if len(stepSpans) != 20 {
		t.Fatalf("resume step spans = %d, want 20", len(stepSpans))
	}
	replayedSteps := 0
	for _, span := range stepSpans {
		if spanBoolAttr(t, span, "relay.replay") {
			replayedSteps++
		}
	}
	if replayedSteps != 13 {
		t.Fatalf("resume replayed step spans = %d, want 13", replayedSteps)
	}
	llmSpans := spansNamed(spans2, "relay.llm")
	if len(llmSpans) != LLMStepCount() {
		t.Fatalf("resume LLM spans = %d, want %d", len(llmSpans), LLMStepCount())
	}
	replayedLLM := 0
	for _, span := range llmSpans {
		if spanBoolAttr(t, span, "relay.replay") {
			replayedLLM++
		}
	}
	if replayedLLM != 6 {
		t.Fatalf("resume replayed LLM spans = %d, want 6", replayedLLM)
	}
	toolSpans := spansNamed(spans2, "relay.tool")
	if len(toolSpans) != 1 {
		t.Fatalf("resume tool spans = %d, want 1", len(toolSpans))
	}
	if spanBoolAttr(t, toolSpans[0], "relay.replay") {
		t.Fatal("send_email tool span marked replay on the lifetime that sent it")
	}

	// Parentage: each lifetime's relay.run segment hangs off the
	// run root identity, and step spans hang off their segment.
	for _, spans := range []tracetest.SpanStubs{spans1, spans2} {
		runSpans := spansNamed(spans, "relay.run.lifetime")
		if len(runSpans) != 1 {
			t.Fatalf("relay.run.lifetime spans = %d, want 1 per lifetime", len(runSpans))
		}
		if got := runSpans[0].Parent.SpanID().String(); got != tracing.RootSpanID(second.RunID) {
			t.Fatalf("relay.run.lifetime parent span ID = %s, want run root %s",
				got, tracing.RootSpanID(second.RunID))
		}
		for _, span := range spansNamed(spans, "relay.step") {
			if span.Parent.SpanID() != runSpans[0].SpanContext.SpanID() {
				t.Fatalf("step span parent = %s, want relay.run span %s",
					span.Parent.SpanID(), runSpans[0].SpanContext.SpanID())
			}
		}
	}

	// Journal records carry the same trace ID, so a record and its
	// span join in either direction.
	records, _, err := h.store.GetJournal(second.RunID, -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range records {
		if rec.TraceID != first.TraceID {
			t.Fatalf("journal %s trace ID = %q, want %q", rec.Kind, rec.TraceID, first.TraceID)
		}
		if rec.SpanID == "" {
			t.Fatalf("journal %s has no span ID", rec.Kind)
		}
	}
	if records[0].Kind != journal.KindRunStarted ||
		records[0].SpanID != tracing.RootSpanID(second.RunID) {
		t.Fatalf("RUN_STARTED span ID = %q, want run root %q",
			records[0].SpanID, tracing.RootSpanID(second.RunID))
	}

	// Tracing must not change execution semantics.
	if h.email.Effects() != 1 || h.email.Attempts() != 1 {
		t.Fatalf("email effects %d attempts %d, want 1/1", h.email.Effects(), h.email.Attempts())
	}
	if got := h.totalLLMCalls(); got != LLMStepCount() {
		t.Fatalf("recorded LLM calls = %d, want %d", got, LLMStepCount())
	}
}

// In the email crash window, the resume lifetime's tool span is a
// reconciliation, not a replay and not a second send, in the same
// trace as the lifetime that crashed.
func TestToolSpanMarksReconciliationAfterEmailCrash(t *testing.T) {
	h := newHarness(t)
	exporter1, provider1 := newInMemoryProvider()
	opts := baseOptions()
	opts.CrashAfterEmailEffect = true
	opts.TracerProvider = provider1
	first, err := Run(h.store, h.llm, h.email, opts)
	if !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("first lifetime err = %v, want ErrSimulatedCrash", err)
	}
	spans1 := exporter1.GetSpans()
	if err := provider1.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	requireOneTrace(t, spans1, first.TraceID)

	h.crashAndReopen()

	exporter2, provider2 := newInMemoryProvider()
	opts = baseOptions()
	opts.TracerProvider = provider2
	second, err := Run(h.store, h.llm, h.email, opts)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	spans2 := exporter2.GetSpans()
	if err := provider2.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if second.TraceID != first.TraceID {
		t.Fatalf("trace ID changed across restart: %s then %s", first.TraceID, second.TraceID)
	}
	requireOneTrace(t, spans2, first.TraceID)
	toolSpans := spansNamed(spans2, "relay.tool")
	if len(toolSpans) != 1 {
		t.Fatalf("resume tool spans = %d, want 1", len(toolSpans))
	}
	if !spanBoolAttr(t, toolSpans[0], "relay.reconciled") {
		t.Fatal("resume tool span not marked reconciled")
	}
	if spanBoolAttr(t, toolSpans[0], "relay.replay") {
		t.Fatal("reconciled tool span marked replay")
	}
	if h.email.Effects() != 1 || h.email.Attempts() != 1 {
		t.Fatalf("email effects %d attempts %d, want 1/1", h.email.Effects(), h.email.Attempts())
	}
}

// A lifetime with no tracer provider still journals the trace ID,
// so a later lifetime with a provider joins the same trace instead
// of starting a new one.
func TestTraceIDJournaledWithoutProvider(t *testing.T) {
	h := newHarness(t)
	opts := baseOptions()
	opts.CrashAfterStep = 3
	first, err := Run(h.store, h.llm, h.email, opts)
	if !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("first lifetime err = %v, want ErrSimulatedCrash", err)
	}
	if first.TraceID == "" {
		t.Fatal("no trace ID returned by provider-less lifetime")
	}
	h.crashAndReopen()

	exporter, provider := newInMemoryProvider()
	opts = baseOptions()
	opts.TracerProvider = provider
	second, err := Run(h.store, h.llm, h.email, opts)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	spans := exporter.GetSpans()
	if err := provider.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if second.TraceID != first.TraceID {
		t.Fatalf("trace ID changed: %s then %s", first.TraceID, second.TraceID)
	}
	requireOneTrace(t, spans, first.TraceID)
}

// A run started before trace IDs were journaled gets the derived
// identity, stable across lifetimes.
func TestLegacyRunWithoutStoredTraceID(t *testing.T) {
	h := newHarness(t)
	opts := baseOptions()
	if _, err := h.store.StartRun(journal.StartRunRequest{
		RunID:               opts.RunID,
		StartIdempotencyKey: "demo-start:" + opts.RunID,
		AgentName:           AgentName,
		CodeVersion:         CodeVersion,
	}); err != nil {
		t.Fatal(err)
	}
	exporter, provider := newInMemoryProvider()
	opts.TracerProvider = provider
	result, err := Run(h.store, h.llm, h.email, opts)
	if err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if err := provider.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := tracing.DeriveTraceID(opts.RunID); result.TraceID != want {
		t.Fatalf("legacy trace ID = %s, want derived %s", result.TraceID, want)
	}
	requireOneTrace(t, spans, result.TraceID)
}
