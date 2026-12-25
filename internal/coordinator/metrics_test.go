package coordinator_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator/relayv1"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// newMetricsClient is newClient plus the server, so the test can
// scrape the metrics exposition the coordinator recorded into.
func newMetricsClient(t *testing.T) (relayv1.RelayCoordinatorClient, *coordinator.Server) {
	t.Helper()
	store, err := journal.Open(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	lis := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	server := coordinator.New(store)
	server.Register(gs)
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
	return relayv1.NewRelayCoordinatorClient(conn), server
}

func scrapeMetrics(t *testing.T, server *coordinator.Server) string {
	t.Helper()
	rec := httptest.NewRecorder()
	server.MetricsHandler().ServeHTTP(rec,
		httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

// TestMetricsRecordRunLifecycle drives one run through start, a
// deduplicated start retry, a step, a tool intent with a
// deduplicated retry, a release and resume by a second owner, a
// reconciled outcome, and completion, then checks the exposition.
// A second run pins the lease-takeover counter via lease expiry.
func TestMetricsRecordRunLifecycle(t *testing.T) {
	client, server := newMetricsClient(t)
	ctx := context.Background()

	token := startRun(t, client, "run-metrics")
	if _, err := client.StartRun(ctx, &relayv1.StartRunRequest{
		RunId: "run-other", StartIdempotencyKey: "start:run-metrics",
		AgentName: "test-agent",
	}); err != nil {
		t.Fatalf("duplicate StartRun: %v", err)
	}
	if _, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header:     header("run-metrics", "run-metrics:0", "plan", token),
		OutputJson: []byte(`{"rows":3}`),
	}); err != nil {
		t.Fatalf("AppendStepCompleted: %v", err)
	}

	key := journal.DeriveIdempotencyKey("run-metrics", "run-metrics:1/tool/0", "send_email", 0)
	intentReq := &relayv1.AppendToolIntentRequest{
		Header:          header("run-metrics", "run-metrics:1", "send_email", token),
		ToolCallId:      "run-metrics:1/tool/0",
		ToolName:        "send_email",
		IdempotencyKey:  key,
		ArgumentsJson:   []byte(`{"to":"a@example.com"}`),
		IdempotencyMode: relayv1.ToolIdempotencyMode_LOOKUP_BY_KEY,
	}
	if _, err := client.AppendToolIntent(ctx, intentReq); err != nil {
		t.Fatalf("AppendToolIntent: %v", err)
	}
	dup, err := client.AppendToolIntent(ctx, intentReq)
	if err != nil {
		t.Fatalf("duplicate AppendToolIntent: %v", err)
	}
	if !dup.GetDeduplicated() {
		t.Fatalf("duplicate intent = %+v, want deduplicated", dup)
	}

	// Release and re-acquire under a second owner: the journal holds
	// progress, so the grant is a resume. The prior holder released,
	// so it is not counted as a takeover.
	if _, err := client.ReleaseRunLease(ctx, &relayv1.ReleaseRunLeaseRequest{
		RunId: "run-metrics", OwnerId: "sdk-1", FencingToken: token,
	}); err != nil {
		t.Fatalf("ReleaseRunLease: %v", err)
	}
	lease, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: "run-metrics", OwnerId: "sdk-2", LeaseDurationMs: 30000,
	})
	if err != nil {
		t.Fatalf("resume AcquireRunLease: %v", err)
	}
	token = lease.GetFencingToken()

	// The pending intent resolves by key on resume: reconciled, and
	// the first committed append after the resume grant.
	if _, err := client.AppendToolOutcome(ctx, &relayv1.AppendToolOutcomeRequest{
		Header:         header("run-metrics", "run-metrics:1", "send_email", token),
		ToolCallId:     "run-metrics:1/tool/0",
		IdempotencyKey: key,
		Status:         relayv1.ToolOutcomeStatus_SUCCEEDED,
		ResultJson:     []byte(`{"message_id":"msg-1"}`),
		Reconciled:     true,
	}); err != nil {
		t.Fatalf("AppendToolOutcome: %v", err)
	}
	if _, err := client.CompleteRun(ctx, &relayv1.CompleteRunRequest{
		Header:     &relayv1.AppendHeader{RunId: "run-metrics", Name: "test-agent", FencingToken: token},
		OutputJson: []byte(`{"done":true}`),
	}); err != nil {
		t.Fatalf("CompleteRun: %v", err)
	}

	// Takeover: a lease expires under sdk-1 and sdk-2 acquires a run
	// with no journaled progress, so takeover counts and resume
	// does not.
	if _, err := client.StartRun(ctx, &relayv1.StartRunRequest{
		RunId: "run-takeover", StartIdempotencyKey: "start:run-takeover",
		AgentName: "test-agent",
	}); err != nil {
		t.Fatalf("StartRun takeover run: %v", err)
	}
	if _, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: "run-takeover", OwnerId: "sdk-1", LeaseDurationMs: 1,
	}); err != nil {
		t.Fatalf("short AcquireRunLease: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: "run-takeover", OwnerId: "sdk-2", LeaseDurationMs: 30000,
	}); err != nil {
		t.Fatalf("takeover AcquireRunLease: %v", err)
	}

	body := scrapeMetrics(t, server)
	for _, line := range []string{
		"relay_runs_started_total 2",
		"relay_runs_completed_total 1",
		`relay_steps_total{outcome="completed"} 1`,
		`relay_journal_appends_total{kind="RUN_STARTED"} 2`,
		`relay_journal_appends_total{kind="TOOL_INTENT"} 1`,
		`relay_append_deduplicated_total{kind="RUN_STARTED"} 1`,
		`relay_append_deduplicated_total{kind="TOOL_INTENT"} 1`,
		"relay_run_resumes_total 1",
		"relay_run_lease_takeovers_total 1",
		`relay_duplicate_side_effects_prevented_total{mechanism="deduplicated_tool_intent"} 1`,
		`relay_duplicate_side_effects_prevented_total{mechanism="reconciled_outcome"} 1`,
		"relay_reconciliations_total 1",
		"relay_resume_recovery_seconds_count 1",
		`relay_journal_append_latency_seconds_count{kind="TOOL_OUTCOME"} 1`,
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("exposition missing line %q\n---\n%s", line, body)
		}
	}
}
