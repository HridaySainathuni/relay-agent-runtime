// Package tracing emits OpenTelemetry spans for Relay runs: one
// trace per run, across process restarts.
//
// The trace ID is persisted in the journal's RUN_STARTED record
// (client-supplied when valid, otherwise derived deterministically
// from the run ID by the coordinator before the record is stored).
// Every later append looks that ID up from the journal, so a
// coordinator or worker that resumes a run after a crash keeps
// emitting into the same trace instead of starting a new one. The
// root span ID is derived deterministically from the run ID too, so
// child spans parent to the same root even when the root was
// emitted by an earlier process lifetime.
//
// Span shape, driven by journal appends the coordinator observes:
//
//   - relay.run: emitted when RUN_STARTED commits.
//   - relay.step: one span per STEP_COMPLETED / STEP_FAILED.
//   - relay.tool: started at TOOL_INTENT, ended at TOOL_OUTCOME, so
//     its duration covers tool execution. An outcome with no open
//     intent span in this process (the intent committed before a
//     crash) emits a span at outcome time marked relay.resumed.
//   - relay.llm: started at LLM_INTENT, ended at LLM_COMPLETED,
//     same resumed rule.
//
// Deduplicated appends emit no span: a retry must not double-count
// work in the trace any more than in the journal.
//
// Work that talks to a journal store directly (the demo runner)
// emits its own spans under the same identity rules, using
// DeriveTraceID, RootSpanID, and RunContext below: a
// relay.run.lifetime segment per process lifetime, relay.step per
// step, and relay.llm / relay.tool child spans, replays marked
// relay.replay. The coordinator path above and the demo path never
// emit for the same run, because a run goes through one or the
// other.
package tracing

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// DeriveTraceID returns the deterministic trace ID for a run whose
// client did not supply one: the first 16 bytes of SHA-256 over a
// namespaced run ID, hex encoded. Deterministic derivation means
// any process can recompute it, but the coordinator still persists
// it in RUN_STARTED so the journal stays the source of truth.
func DeriveTraceID(runID string) string {
	sum := sha256.Sum256([]byte("relay/trace/" + runID))
	if sum == ([32]byte{}) {
		sum[0] = 1
	}
	return hex.EncodeToString(sum[:16])
}

// ValidTraceID reports whether s is a 32-hex-digit, non-zero trace
// ID as W3C trace context requires.
func ValidTraceID(s string) bool {
	if len(s) != 32 {
		return false
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return false
	}
	for _, c := range b {
		if c != 0 {
			return true
		}
	}
	return false
}

// rootSpanID derives the run root span's ID from the run ID, so
// children emitted after a restart parent to the root span an
// earlier lifetime emitted.
func rootSpanID(runID string) trace.SpanID {
	sum := sha256.Sum256([]byte("relay/root-span/" + runID))
	var id trace.SpanID
	copy(id[:], sum[:8])
	if !id.IsValid() {
		id[0] = 1
	}
	return id
}

// RootSpanID returns the run root span's ID as 16 hex characters,
// the form journal records carry.
func RootSpanID(runID string) string {
	return rootSpanID(runID).String()
}

// RunContext returns a context carrying the run's root as a remote
// parent, for direct-store runners emitting their own spans. A
// stored trace ID that is not valid falls back to the derived ID,
// matching the coordinator's rule.
func RunContext(ctx context.Context, runID, traceID string) context.Context {
	return runContext(ctx, runID, traceID)
}

// runContext builds a remote parent context carrying the run's
// trace ID and root span ID. Spans started from it join the run's
// trace and parent to the root, whichever lifetime emitted it.
func runContext(ctx context.Context, runID, traceID string) context.Context {
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil || !tid.IsValid() {
		tid, _ = trace.TraceIDFromHex(DeriveTraceID(runID))
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     rootSpanID(runID),
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	return trace.ContextWithRemoteSpanContext(ctx, sc)
}

// Tracer emits run spans from journal appends. Safe for concurrent
// use. Open intent spans are held until their outcome commits; an
// intent whose outcome never arrives in this process leaves one map
// entry, bounded by in-flight tool and LLM calls.
type Tracer struct {
	tracer trace.Tracer

	mu   sync.Mutex
	open map[string]trace.Span
}

// New returns a Tracer emitting through tp. A nil tp uses the
// global provider, which is a no-op until Setup installs one.
func New(tp trace.TracerProvider) *Tracer {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	return &Tracer{
		tracer: tp.Tracer("github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"),
		open:   map[string]trace.Span{},
	}
}

// RecordAppend emits the span for one committed journal append.
// traceID is the run's persisted trace ID from RUN_STARTED.
// Deduplicated retries emit nothing.
func (t *Tracer) RecordAppend(ctx context.Context, rec journal.Record, traceID string, deduplicated bool) {
	if deduplicated {
		return
	}
	parent := runContext(ctx, rec.RunID, traceID)
	attrs := []attribute.KeyValue{
		attribute.String("relay.run_id", rec.RunID),
		attribute.String("relay.record_kind", string(rec.Kind)),
		attribute.Int64("relay.journal_seq", rec.Seq),
	}
	if rec.StepID != "" {
		attrs = append(attrs, attribute.String("relay.step_id", rec.StepID))
	}
	if rec.Name != "" {
		attrs = append(attrs, attribute.String("relay.name", rec.Name))
	}
	if rec.Attempt != 0 {
		attrs = append(attrs, attribute.Int("relay.attempt", rec.Attempt))
	}
	attrs = append(attrs, payloadAttrs(rec)...)

	switch rec.Kind {
	case journal.KindRunStarted:
		// Root span: start and end at commit time, with the
		// deterministic span ID children parent to. It is a marker
		// for the run, not a duration measurement, because a run
		// can outlive the process that started it.
		rootCtx := context.WithValue(parent, rootSpanKey{}, rootSpanID(rec.RunID))
		_, span := t.tracer.Start(rootCtx, "relay.run",
			trace.WithAttributes(attrs...),
			trace.WithTimestamp(rec.CreatedAt))
		span.End(trace.WithTimestamp(rec.CreatedAt))
	case journal.KindStepCompleted, journal.KindStepFailed:
		_, span := t.tracer.Start(parent, "relay.step",
			trace.WithAttributes(attrs...),
			trace.WithTimestamp(rec.CreatedAt))
		if rec.Kind == journal.KindStepFailed {
			span.SetStatus(codes.Error, "step failed")
		}
		span.End(trace.WithTimestamp(rec.CreatedAt))
	case journal.KindToolIntent, journal.KindLLMIntent:
		name := "relay.tool"
		if rec.Kind == journal.KindLLMIntent {
			name = "relay.llm"
		}
		_, span := t.tracer.Start(parent, name,
			trace.WithAttributes(attrs...),
			trace.WithTimestamp(rec.CreatedAt))
		t.mu.Lock()
		t.open[openKey(rec)] = span
		t.mu.Unlock()
	case journal.KindToolOutcome, journal.KindLLMCompleted:
		name := "relay.tool"
		if rec.Kind == journal.KindLLMCompleted {
			name = "relay.llm"
		}
		t.mu.Lock()
		span, ok := t.open[openKey(rec)]
		if ok {
			delete(t.open, openKey(rec))
		}
		t.mu.Unlock()
		if !ok {
			// Intent committed in an earlier lifetime. Emit the
			// span now, marked resumed, rather than dropping the
			// outcome from the trace.
			attrs = append(attrs, attribute.Bool("relay.resumed", true))
			_, span = t.tracer.Start(parent, name,
				trace.WithAttributes(attrs...),
				trace.WithTimestamp(rec.CreatedAt))
		} else {
			span.SetAttributes(attrs...)
		}
		if outcomeFailed(rec) {
			span.SetStatus(codes.Error, "outcome failed")
		}
		span.End(trace.WithTimestamp(rec.CreatedAt))
	case journal.KindRunCompleted, journal.KindRunFailed, journal.KindRunHalted:
		_, span := t.tracer.Start(parent, "relay.run.terminal",
			trace.WithAttributes(attrs...),
			trace.WithTimestamp(rec.CreatedAt))
		if rec.Kind != journal.KindRunCompleted {
			span.SetStatus(codes.Error, strings.ToLower(string(rec.Kind)))
		}
		span.End(trace.WithTimestamp(rec.CreatedAt))
	}
}

func openKey(rec journal.Record) string {
	kind := "tool"
	if rec.Kind == journal.KindLLMIntent || rec.Kind == journal.KindLLMCompleted {
		kind = "llm"
	}
	return rec.RunID + "\x00" + kind + "\x00" + rec.StepID
}

// payloadAttrs lifts a few non-sensitive payload fields onto the
// span: tool name, model, provider, token usage, reconciled flag.
// Arguments, results, and responses never become attributes.
func payloadAttrs(rec journal.Record) []attribute.KeyValue {
	if len(rec.Payload) == 0 {
		return nil
	}
	var p struct {
		ToolName   string `json:"tool_name"`
		Model      string `json:"model"`
		Provider   string `json:"provider"`
		Reconciled bool   `json:"reconciled"`
		Usage      *struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Payload, &p); err != nil {
		return nil
	}
	var attrs []attribute.KeyValue
	if p.ToolName != "" {
		attrs = append(attrs, attribute.String("relay.tool_name", p.ToolName))
	}
	if p.Model != "" {
		attrs = append(attrs, attribute.String("relay.llm_model", p.Model))
	}
	if p.Provider != "" {
		attrs = append(attrs, attribute.String("relay.llm_provider", p.Provider))
	}
	if p.Reconciled {
		attrs = append(attrs, attribute.Bool("relay.reconciled", true))
	}
	if p.Usage != nil {
		attrs = append(attrs,
			attribute.Int64("relay.llm_prompt_tokens", p.Usage.PromptTokens),
			attribute.Int64("relay.llm_completion_tokens", p.Usage.CompletionTokens))
	}
	return attrs
}

func outcomeFailed(rec journal.Record) bool {
	var p struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Payload, &p); err != nil {
		return false
	}
	return p.Status == journal.OutcomeFailedNoEffect
}

// Setup installs a global tracer provider from environment config
// and returns its shutdown function. Configuration follows the
// OpenTelemetry environment conventions:
//
//   - OTEL_TRACES_EXPORTER: "none" (default when no endpoint is
//     set), "stdout", or "otlp".
//   - OTEL_EXPORTER_OTLP_ENDPOINT: collector base URL for "otlp";
//     setting it without OTEL_TRACES_EXPORTER selects "otlp".
//   - OTEL_SERVICE_NAME: defaults to "relay-coordinator".
//
// With the exporter off, spans are no-ops and Setup returns a
// shutdown that does nothing. Callers must call shutdown on exit so
// batched spans flush.
func Setup(ctx context.Context) (func(context.Context) error, error) {
	return setup(ctx, os.Getenv)
}

func setup(ctx context.Context, getenv func(string) string) (func(context.Context) error, error) {
	exporterName := strings.ToLower(strings.TrimSpace(getenv("OTEL_TRACES_EXPORTER")))
	endpoint := strings.TrimSpace(getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if exporterName == "" {
		if endpoint != "" {
			exporterName = "otlp"
		} else {
			exporterName = "none"
		}
	}
	if exporterName == "none" {
		return func(context.Context) error { return nil }, nil
	}

	var exporter sdktrace.SpanExporter
	var err error
	switch exporterName {
	case "stdout":
		exporter, err = stdouttrace.New()
	case "otlp":
		opts := []otlptracehttp.Option{}
		if endpoint != "" {
			opts = append(opts, otlptracehttp.WithEndpointURL(endpoint))
		}
		exporter, err = otlptracehttp.New(ctx, opts...)
	default:
		return nil, fmt.Errorf("tracing: OTEL_TRACES_EXPORTER %q is not none, stdout, or otlp", exporterName)
	}
	if err != nil {
		return nil, fmt.Errorf("tracing: create %s exporter: %w", exporterName, err)
	}

	serviceName := strings.TrimSpace(getenv("OTEL_SERVICE_NAME"))
	if serviceName == "" {
		serviceName = "relay-coordinator"
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(serviceName)))
	if err != nil {
		return nil, fmt.Errorf("tracing: resource: %w", err)
	}
	processor := sdktrace.NewBatchSpanProcessor(exporter)
	if exporterName == "stdout" {
		processor = sdktrace.NewSimpleSpanProcessor(exporter)
	}
	tp := NewProvider(processor, res)
	otel.SetTracerProvider(tp)
	return func(shutdownCtx context.Context) error {
		// Bound the flush so a dead collector cannot hang shutdown.
		flushCtx, cancel := context.WithTimeout(shutdownCtx, 5*time.Second)
		defer cancel()
		return tp.Shutdown(flushCtx)
	}, nil
}

type rootSpanKey struct{}

// idGenerator gives the relay.run root span its deterministic ID
// (marked in the start context) and random IDs to everything else.
// Without it, children emitted after a restart could not parent to
// a root span whose random ID died with the earlier process.
type idGenerator struct{}

func (idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	var tid trace.TraceID
	_, _ = rand.Read(tid[:])
	if !tid.IsValid() {
		tid[0] = 1
	}
	return tid, idGenerator{}.NewSpanID(ctx, tid)
}

func (idGenerator) NewSpanID(ctx context.Context, _ trace.TraceID) trace.SpanID {
	if id, ok := ctx.Value(rootSpanKey{}).(trace.SpanID); ok && id.IsValid() {
		return id
	}
	var sid trace.SpanID
	_, _ = rand.Read(sid[:])
	if !sid.IsValid() {
		sid[0] = 1
	}
	return sid
}

// NewProvider builds the tracer provider Relay spans require: the
// deterministic root-span ID generator plus always-sample, since a
// run trace with holes is worse than the export cost at Relay's
// span volume. Tests pass an in-memory processor; Setup passes the
// configured exporter processor.
func NewProvider(processor sdktrace.SpanProcessor, res *resource.Resource) *sdktrace.TracerProvider {
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSpanProcessor(processor),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithIDGenerator(idGenerator{}),
	}
	if res != nil {
		opts = append(opts, sdktrace.WithResource(res))
	}
	return sdktrace.NewTracerProvider(opts...)
}
