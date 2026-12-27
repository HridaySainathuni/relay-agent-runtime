package coordinator_test

import (
	"context"
	"net"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator/relayv1"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"
)

// serveTracing starts one coordinator lifetime over store, emitting
// spans into recorder. Calling it again over the same store models
// a coordinator restart: fresh server, empty trace-ID cache, same
// journal.
func serveTracing(t *testing.T, store *journal.Store, recorder *tracetest.SpanRecorder) relayv1.RelayCoordinatorClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	tp := tracing.NewProvider(recorder, nil)
	coordinator.NewWithTracerProvider(store, tp).Register(gs)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return relayv1.NewRelayCoordinatorClient(conn)
}

// TestTracePerRunAcrossCoordinatorRestart drives a run through two
// coordinator lifetimes sharing one journal and an in-memory
// exporter: start and tool intent in the first, then resume in the
// second for the outcome, an LLM pair, a step, and completion.
// Every span must carry the trace ID persisted in RUN_STARTED.
func TestTracePerRunAcrossCoordinatorRestart(t *testing.T) {
	store, err := journal.Open(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	recorder := tracetest.NewSpanRecorder()
	ctx := context.Background()
	runID := "run-trace"

	// First lifetime. No client trace ID: the coordinator derives
	// and persists one.
	first := serveTracing(t, store, recorder)
	token := startRun(t, first, runID)
	if _, err := first.AppendToolIntent(ctx, &relayv1.AppendToolIntentRequest{
		Header:         header(runID, runID+":send", "send_email", token),
		ToolName:       "send_email",
		ToolCallId:     "call-1",
		IdempotencyKey: "idem-send",
		ArgumentsJson:  []byte(`{"to":"a@example.com"}`),
	}); err != nil {
		t.Fatalf("AppendToolIntent: %v", err)
	}
	if _, err := first.ReleaseRunLease(ctx, &relayv1.ReleaseRunLeaseRequest{
		RunId: runID, OwnerId: "sdk-1", FencingToken: token,
	}); err != nil {
		t.Fatalf("ReleaseRunLease: %v", err)
	}

	// Restart: new server over the same journal. It has never seen
	// this run, so the trace ID must come from RUN_STARTED.
	second := serveTracing(t, store, recorder)
	lease, err := second.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: runID, OwnerId: "sdk-2", LeaseDurationMs: 30000,
	})
	if err != nil {
		t.Fatalf("AcquireRunLease after restart: %v", err)
	}
	token = lease.GetFencingToken()
	if _, err := second.AppendToolOutcome(ctx, &relayv1.AppendToolOutcomeRequest{
		Header:         header(runID, runID+":send", "send_email", token),
		ToolCallId:     "call-1",
		IdempotencyKey: "idem-send",
		Status:         relayv1.ToolOutcomeStatus_SUCCEEDED,
		ResultJson:     []byte(`{"receipt":"r1"}`),
		Reconciled:     true,
	}); err != nil {
		t.Fatalf("AppendToolOutcome: %v", err)
	}
	if _, err := second.AppendLLMIntent(ctx, &relayv1.AppendLLMIntentRequest{
		Header:         header(runID, runID+":think", "llm", token),
		Provider:       "fixture",
		Model:          "recorded",
		IdempotencyKey: "idem-llm",
		RequestJson:    []byte(`{"messages":[]}`),
	}); err != nil {
		t.Fatalf("AppendLLMIntent: %v", err)
	}
	if _, err := second.AppendLLMCompleted(ctx, &relayv1.AppendLLMCompletedRequest{
		Header:           header(runID, runID+":think", "llm", token),
		IdempotencyKey:   "idem-llm",
		ResponseJson:     []byte(`{"text":"done"}`),
		PromptTokens:     10,
		CompletionTokens: 5,
	}); err != nil {
		t.Fatalf("AppendLLMCompleted: %v", err)
	}
	if _, err := second.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header:     header(runID, runID+":plan", "plan", token),
		OutputJson: []byte(`{"rows":3}`),
	}); err != nil {
		t.Fatalf("AppendStepCompleted: %v", err)
	}
	if _, err := second.CompleteRun(ctx, &relayv1.CompleteRunRequest{
		Header:     header(runID, "", "", token),
		OutputJson: []byte(`{"ok":true}`),
	}); err != nil {
		t.Fatalf("CompleteRun: %v", err)
	}

	// The persisted trace ID is the derived one, and journal records
	// appended after the restart carry it too.
	records, _, err := store.GetJournal(runID, -1, 100)
	if err != nil {
		t.Fatalf("GetJournal: %v", err)
	}
	wantTraceID := tracing.DeriveTraceID(runID)
	for _, r := range records {
		if r.TraceID != wantTraceID {
			t.Errorf("record seq %d (%s) trace ID = %q, want %q",
				r.Seq, r.Kind, r.TraceID, wantTraceID)
		}
	}

	spans := recorder.Ended()
	names := map[string]bool{}
	for _, s := range spans {
		names[s.Name()] = true
		if got := s.SpanContext().TraceID().String(); got != wantTraceID {
			t.Errorf("span %s trace ID = %s, want %s", s.Name(), got, wantTraceID)
		}
	}
	for _, name := range []string{
		"relay.run", "relay.tool", "relay.llm", "relay.step", "relay.run.terminal",
	} {
		if !names[name] {
			t.Errorf("missing span %s; got %v", name, names)
		}
	}
}
