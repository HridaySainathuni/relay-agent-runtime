package tracing

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

func rec(runID, stepID string, kind journal.Kind, seq int64, payload string) journal.Record {
	return journal.Record{
		RunID:     runID,
		StepID:    stepID,
		Kind:      kind,
		Seq:       seq,
		CreatedAt: time.Unix(1700000000+seq, 0),
		Payload:   json.RawMessage(payload),
	}
}

// TestSameTraceAcrossRestart is the Week 3 mentor requirement: a
// run started in one process lifetime and resumed in another emits
// every span into one trace, parented to the same root.
func TestSameTraceAcrossRestart(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := NewProvider(recorder, nil)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	runID := "run-1"
	traceID := DeriveTraceID(runID)
	ctx := context.Background()

	// First lifetime: run starts, tool intent commits, process dies
	// before the outcome.
	first := New(tp)
	first.RecordAppend(ctx, rec(runID, "", journal.KindRunStarted, 0, `{}`), traceID, false)
	first.RecordAppend(ctx, rec(runID, "send", journal.KindToolIntent, 1,
		`{"tool_name":"send_email"}`), traceID, false)

	// Second lifetime: fresh Tracer, no open spans. Outcome, an LLM
	// pair, a step, and completion all resume the same trace.
	second := New(tp)
	second.RecordAppend(ctx, rec(runID, "send", journal.KindToolOutcome, 2,
		`{"status":"succeeded","reconciled":true}`), traceID, false)
	second.RecordAppend(ctx, rec(runID, "think", journal.KindLLMIntent, 3,
		`{"model":"recorded","provider":"fixture"}`), traceID, false)
	second.RecordAppend(ctx, rec(runID, "think", journal.KindLLMCompleted, 4,
		`{"usage":{"prompt_tokens":10,"completion_tokens":5}}`), traceID, false)
	second.RecordAppend(ctx, rec(runID, "plan", journal.KindStepCompleted, 5, `{}`), traceID, false)
	second.RecordAppend(ctx, rec(runID, "", journal.KindRunCompleted, 6, `{}`), traceID, false)

	spans := recorder.Ended()
	// root, resumed tool, llm, step, terminal. The first lifetime's
	// open tool intent never ended, so it is not exported.
	if len(spans) != 5 {
		t.Fatalf("ended spans = %d, want 5: %v", len(spans), spanNames(spans))
	}
	var root sdktrace.ReadOnlySpan
	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range spans {
		if got := s.SpanContext().TraceID().String(); got != traceID {
			t.Errorf("span %s trace ID = %s, want %s", s.Name(), got, traceID)
		}
		byName[s.Name()] = s
		if s.Name() == "relay.run" {
			root = s
		}
	}
	if root == nil {
		t.Fatal("no relay.run root span")
	}
	if root.SpanContext().SpanID() != rootSpanID(runID) {
		t.Errorf("root span ID = %s, want deterministic %s",
			root.SpanContext().SpanID(), rootSpanID(runID))
	}
	for _, name := range []string{"relay.tool", "relay.llm", "relay.step", "relay.run.terminal"} {
		s, ok := byName[name]
		if !ok {
			t.Fatalf("missing span %s in %v", name, spanNames(spans))
		}
		if s.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Errorf("span %s parent = %s, want root %s",
				name, s.Parent().SpanID(), root.SpanContext().SpanID())
		}
	}
	tool := byName["relay.tool"]
	if !hasAttr(tool, "relay.resumed", true) {
		t.Error("resumed tool span lacks relay.resumed=true")
	}
	if !hasAttr(tool, "relay.reconciled", true) {
		t.Error("tool span lacks relay.reconciled=true")
	}
	llm := byName["relay.llm"]
	if !hasAttr(llm, "relay.llm_prompt_tokens", int64(10)) {
		t.Error("llm span lacks prompt token attribute")
	}
}

// TestIntentOutcomeOneSpan: within one lifetime, intent and
// outcome are a single span whose duration covers execution, and
// deduplicated retries emit nothing.
func TestIntentOutcomeOneSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := NewProvider(recorder, nil)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	tr := New(tp)
	ctx := context.Background()
	traceID := DeriveTraceID("run-2")
	tr.RecordAppend(ctx, rec("run-2", "send", journal.KindToolIntent, 1,
		`{"tool_name":"send_email"}`), traceID, false)
	tr.RecordAppend(ctx, rec("run-2", "send", journal.KindToolIntent, 1,
		`{"tool_name":"send_email"}`), traceID, true) // dedup retry
	tr.RecordAppend(ctx, rec("run-2", "send", journal.KindToolOutcome, 2,
		`{"status":"failed_no_effect"}`), traceID, false)

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1: %v", len(spans), spanNames(spans))
	}
	s := spans[0]
	if !s.StartTime().Equal(time.Unix(1700000001, 0)) ||
		!s.EndTime().Equal(time.Unix(1700000002, 0)) {
		t.Errorf("span window = %v..%v, want intent..outcome", s.StartTime(), s.EndTime())
	}
	if s.Status().Code.String() != "Error" {
		t.Errorf("failed outcome status = %v, want Error", s.Status().Code)
	}
	if hasAttr(s, "relay.resumed", true) {
		t.Error("same-lifetime tool span wrongly marked resumed")
	}
}

func TestTraceIDHelpers(t *testing.T) {
	if DeriveTraceID("run-1") != DeriveTraceID("run-1") {
		t.Error("DeriveTraceID not deterministic")
	}
	if DeriveTraceID("run-1") == DeriveTraceID("run-2") {
		t.Error("DeriveTraceID collides across runs")
	}
	if !ValidTraceID(DeriveTraceID("run-1")) {
		t.Error("derived ID not valid")
	}
	for _, bad := range []string{"", "xyz", "00000000000000000000000000000000",
		"0123456789abcdef0123456789abcdeg"} {
		if ValidTraceID(bad) {
			t.Errorf("ValidTraceID(%q) = true, want false", bad)
		}
	}
}

func TestSetupExporterConfig(t *testing.T) {
	ctx := context.Background()
	// Default: off, no error, shutdown is a no-op.
	shutdown, err := setup(ctx, func(string) string { return "" })
	if err != nil {
		t.Fatalf("setup none: %v", err)
	}
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown none: %v", err)
	}
	// Unknown exporter is a config error, not a silent no-op.
	env := map[string]string{"OTEL_TRACES_EXPORTER": "jaeger"}
	if _, err := setup(ctx, func(k string) string { return env[k] }); err == nil {
		t.Fatal("setup jaeger: want error")
	}
	// Endpoint alone selects otlp.
	env = map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318"}
	shutdown, err = setup(ctx, func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("setup otlp: %v", err)
	}
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown otlp: %v", err)
	}
}

func spanNames(spans []sdktrace.ReadOnlySpan) []string {
	names := make([]string, len(spans))
	for i, s := range spans {
		names[i] = s.Name()
	}
	return names
}

func hasAttr(s sdktrace.ReadOnlySpan, key string, want any) bool {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.AsInterface() == want
		}
	}
	return false
}
