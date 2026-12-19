package coordinator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator/relayv1"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// newClient starts a coordinator over a temp journal store on an
// in-process bufconn listener and returns a real gRPC client for it.
// Every test goes through the wire: generated stubs, protobuf
// encoding, and status codes, not direct method calls.
func newClient(t *testing.T) (relayv1.RelayCoordinatorClient, grpc_health_v1.HealthClient) {
	t.Helper()
	store, err := journal.Open(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	lis := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	coordinator.New(store).Register(gs)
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
	return relayv1.NewRelayCoordinatorClient(conn), grpc_health_v1.NewHealthClient(conn)
}

func startRun(t *testing.T, client relayv1.RelayCoordinatorClient, runID string) int64 {
	t.Helper()
	ctx := context.Background()
	resp, err := client.StartRun(ctx, &relayv1.StartRunRequest{
		RunId:               runID,
		StartIdempotencyKey: "start:" + runID,
		AgentName:           "test-agent",
		CodeVersion:         "test-v1",
		InputJson:           []byte(`{"topic":"relay"}`),
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	if resp.GetRunId() != runID || resp.GetDeduplicated() || resp.GetStatus() != relayv1.RunStatus_RUNNING {
		t.Fatalf("StartRun = %+v, want fresh running run %s", resp, runID)
	}
	lease, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: runID, OwnerId: "sdk-1", LeaseDurationMs: 30000,
	})
	if err != nil {
		t.Fatalf("AcquireRunLease: %v", err)
	}
	if lease.GetFencingToken() == 0 || lease.GetJournalLength() != 1 {
		t.Fatalf("AcquireRunLease = %+v, want nonzero token and journal length 1", lease)
	}
	return lease.GetFencingToken()
}

func header(runID, stepID, name string, token int64) *relayv1.AppendHeader {
	return &relayv1.AppendHeader{
		RunId: runID, StepId: stepID, Attempt: 1, Name: name, FencingToken: token,
	}
}

// TestRoundTripAndDuplicateIntent is the core slice test: start a
// run, journal a tool intent, retry the identical intent append
// (the lost-acknowledgement case), journal the outcome, and read
// the journal back. The duplicate intent must return the stored
// record with deduplicated=true and write nothing.
func TestRoundTripAndDuplicateIntent(t *testing.T) {
	client, healthClient := newClient(t)
	ctx := context.Background()

	health, err := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health Check: %v", err)
	}
	if health.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, want SERVING", health.GetStatus())
	}

	token := startRun(t, client, "run-1")

	// Repeated start with the same start key returns the stored run,
	// even under a different run ID.
	dupStart, err := client.StartRun(ctx, &relayv1.StartRunRequest{
		RunId: "run-other", StartIdempotencyKey: "start:run-1", AgentName: "test-agent",
	})
	if err != nil {
		t.Fatalf("duplicate StartRun: %v", err)
	}
	if !dupStart.GetDeduplicated() || dupStart.GetRunId() != "run-1" {
		t.Fatalf("duplicate StartRun = %+v, want deduplicated run-1", dupStart)
	}

	key := journal.DeriveIdempotencyKey("run-1", "run-1:0/tool/0", "send_email", 0)
	intentReq := &relayv1.AppendToolIntentRequest{
		Header:          header("run-1", "run-1:0", "send_email", token),
		ToolCallId:      "run-1:0/tool/0",
		ToolName:        "send_email",
		IdempotencyKey:  key,
		ArgumentsJson:   []byte(`{"to":"a@example.com","subject":"hi"}`),
		IdempotencyMode: relayv1.ToolIdempotencyMode_LOOKUP_BY_KEY,
	}
	intent, err := client.AppendToolIntent(ctx, intentReq)
	if err != nil {
		t.Fatalf("AppendToolIntent: %v", err)
	}
	if intent.GetDeduplicated() {
		t.Fatalf("first intent deduplicated, want stored")
	}
	stored := intent.GetStoredRecord()
	if stored.GetKind() != relayv1.RecordKind_TOOL_INTENT || stored.GetSeq() != 1 ||
		stored.GetIdempotencyKey() != key || stored.GetInputHash() == "" {
		t.Fatalf("stored intent = %+v, want TOOL_INTENT seq 1 with key and input hash", stored)
	}

	duplicate, err := client.AppendToolIntent(ctx, intentReq)
	if err != nil {
		t.Fatalf("duplicate AppendToolIntent: %v", err)
	}
	if !duplicate.GetDeduplicated() {
		t.Fatalf("duplicate intent not marked deduplicated: %+v", duplicate)
	}
	if duplicate.GetStoredRecord().GetSeq() != stored.GetSeq() {
		t.Fatalf("duplicate intent seq = %d, want stored seq %d",
			duplicate.GetStoredRecord().GetSeq(), stored.GetSeq())
	}

	outcomeReq := &relayv1.AppendToolOutcomeRequest{
		Header:         header("run-1", "run-1:0", "send_email", token),
		ToolCallId:     "run-1:0/tool/0",
		IdempotencyKey: key,
		Status:         relayv1.ToolOutcomeStatus_SUCCEEDED,
		ResultJson:     []byte(`{"message_id":"msg-1"}`),
	}
	outcome, err := client.AppendToolOutcome(ctx, outcomeReq)
	if err != nil {
		t.Fatalf("AppendToolOutcome: %v", err)
	}
	if outcome.GetDeduplicated() || outcome.GetStoredRecord().GetSeq() != 2 {
		t.Fatalf("outcome = %+v, want stored seq 2", outcome)
	}
	dupOutcome, err := client.AppendToolOutcome(ctx, outcomeReq)
	if err != nil {
		t.Fatalf("duplicate AppendToolOutcome: %v", err)
	}
	if !dupOutcome.GetDeduplicated() || dupOutcome.GetStoredRecord().GetSeq() != 2 {
		t.Fatalf("duplicate outcome = %+v, want deduplicated seq 2", dupOutcome)
	}

	// Read the journal back in pages of 2: RUN_STARTED, TOOL_INTENT,
	// then TOOL_OUTCOME. The duplicates wrote nothing.
	page1, err := client.GetJournal(ctx, &relayv1.GetJournalRequest{
		RunId: "run-1", AfterSeq: -1, PageSize: 2,
	})
	if err != nil {
		t.Fatalf("GetJournal page 1: %v", err)
	}
	if len(page1.GetRecords()) != 2 || !page1.GetHasMore() || page1.GetNextAfterSeq() != 1 {
		t.Fatalf("page 1 = %d records has_more=%v next=%d, want 2/true/1",
			len(page1.GetRecords()), page1.GetHasMore(), page1.GetNextAfterSeq())
	}
	if page1.GetRecords()[0].GetKind() != relayv1.RecordKind_RUN_STARTED ||
		page1.GetRecords()[1].GetKind() != relayv1.RecordKind_TOOL_INTENT {
		t.Fatalf("page 1 kinds = %v, %v", page1.GetRecords()[0].GetKind(), page1.GetRecords()[1].GetKind())
	}
	var intentPayload struct {
		ToolName string `json:"tool_name"`
		Mode     string `json:"idempotency_mode"`
	}
	if err := json.Unmarshal(page1.GetRecords()[1].GetPayloadJson(), &intentPayload); err != nil {
		t.Fatalf("decode intent payload: %v", err)
	}
	if intentPayload.ToolName != "send_email" || intentPayload.Mode != "LOOKUP_BY_KEY" {
		t.Fatalf("intent payload = %+v", intentPayload)
	}
	page2, err := client.GetJournal(ctx, &relayv1.GetJournalRequest{
		RunId: "run-1", AfterSeq: page1.GetNextAfterSeq(), PageSize: 2,
	})
	if err != nil {
		t.Fatalf("GetJournal page 2: %v", err)
	}
	if len(page2.GetRecords()) != 1 || page2.GetHasMore() ||
		page2.GetRecords()[0].GetKind() != relayv1.RecordKind_TOOL_OUTCOME {
		t.Fatalf("page 2 = %+v, want one TOOL_OUTCOME, no more", page2)
	}

	complete, err := client.CompleteRun(ctx, &relayv1.CompleteRunRequest{
		Header:     &relayv1.AppendHeader{RunId: "run-1", Name: "test-agent", FencingToken: token},
		OutputJson: []byte(`{"done":true}`),
	})
	if err != nil {
		t.Fatalf("CompleteRun: %v", err)
	}
	if complete.GetStoredRecord().GetKind() != relayv1.RecordKind_RUN_COMPLETED {
		t.Fatalf("complete = %+v", complete)
	}
	run, err := client.GetRun(ctx, &relayv1.GetRunRequest{RunId: "run-1"})
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.GetStatus() != relayv1.RunStatus_COMPLETED || run.GetJournalLength() != 4 ||
		run.GetLeaseOwnerId() != "sdk-1" || run.GetFencingToken() != token {
		t.Fatalf("GetRun = %+v, want completed, length 4, owner sdk-1", run)
	}
}

// TestStepLLMAndTerminalRPCs covers the remaining append RPCs:
// step completed/failed, LLM intent/completed, fail, and halt.
func TestStepLLMAndTerminalRPCs(t *testing.T) {
	client, _ := newClient(t)
	ctx := context.Background()
	token := startRun(t, client, "run-2")

	if _, err := client.AppendStepFailed(ctx, &relayv1.AppendStepFailedRequest{
		Header:       header("run-2", "run-2:0", "fetch", token),
		ErrorType:    "timeout",
		ErrorMessage: "source timed out",
		Retryable:    true,
	}); err != nil {
		t.Fatalf("AppendStepFailed: %v", err)
	}
	h := header("run-2", "run-2:0", "fetch", token)
	h.Attempt = 2
	step, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header: h, OutputJson: []byte(`{"rows":3}`),
	})
	if err != nil {
		t.Fatalf("AppendStepCompleted: %v", err)
	}
	if step.GetStoredRecord().GetKind() != relayv1.RecordKind_STEP_COMPLETED {
		t.Fatalf("step = %+v", step)
	}

	llmKey := journal.DeriveIdempotencyKey("run-2", "run-2:1/llm/0", "llm:summarize", 0)
	llmIntent, err := client.AppendLLMIntent(ctx, &relayv1.AppendLLMIntentRequest{
		Header:         header("run-2", "run-2:1", "summarize", token),
		Provider:       "recorded",
		Model:          "fixture",
		RequestHash:    "abc123",
		IdempotencyKey: llmKey,
		RequestJson:    []byte(`{"messages":[{"role":"user","content":"hi"}]}`),
	})
	if err != nil {
		t.Fatalf("AppendLLMIntent: %v", err)
	}
	if llmIntent.GetStoredRecord().GetInputHash() != "abc123" {
		t.Fatalf("LLM intent input hash = %q, want request_hash abc123",
			llmIntent.GetStoredRecord().GetInputHash())
	}
	llmDone, err := client.AppendLLMCompleted(ctx, &relayv1.AppendLLMCompletedRequest{
		Header:            header("run-2", "run-2:1", "summarize", token),
		IdempotencyKey:    llmKey,
		ResponseJson:      []byte(`{"content":"summary"}`),
		PromptTokens:      10,
		CompletionTokens:  5,
		ProviderRequestId: "req-1",
		LatencyMs:         42,
	})
	if err != nil {
		t.Fatalf("AppendLLMCompleted: %v", err)
	}
	var llmPayload struct {
		Usage struct {
			TotalTokens int64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(llmDone.GetStoredRecord().GetPayloadJson(), &llmPayload); err != nil {
		t.Fatalf("decode LLM payload: %v", err)
	}
	if llmPayload.Usage.TotalTokens != 15 {
		t.Fatalf("total tokens = %d, want 15", llmPayload.Usage.TotalTokens)
	}

	halt, err := client.HaltRun(ctx, &relayv1.HaltRunRequest{
		Header: &relayv1.AppendHeader{RunId: "run-2", FencingToken: token},
		Reason: "unreconciled_intent",
		Detail: "operator decision needed",
	})
	if err != nil {
		t.Fatalf("HaltRun: %v", err)
	}
	if halt.GetStoredRecord().GetKind() != relayv1.RecordKind_RUN_HALTED {
		t.Fatalf("halt = %+v", halt)
	}
	run, err := client.GetRun(ctx, &relayv1.GetRunRequest{RunId: "run-2"})
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.GetStatus() != relayv1.RunStatus_HALTED {
		t.Fatalf("status = %v, want HALTED", run.GetStatus())
	}

	// FailRun on a second run.
	token3 := startRun(t, client, "run-3")
	fail, err := client.FailRun(ctx, &relayv1.FailRunRequest{
		Header:       &relayv1.AppendHeader{RunId: "run-3", FencingToken: token3},
		ErrorType:    "divergence",
		ErrorMessage: "input hash changed",
		LastStepId:   "run-3:0",
	})
	if err != nil {
		t.Fatalf("FailRun: %v", err)
	}
	if fail.GetStoredRecord().GetKind() != relayv1.RecordKind_RUN_FAILED {
		t.Fatalf("fail = %+v", fail)
	}
}

// TestLeaseLifecycle: renew keeps the token, release fences appends
// until a new grant, and a held lease rejects another owner.
func TestLeaseLifecycle(t *testing.T) {
	client, _ := newClient(t)
	ctx := context.Background()
	token := startRun(t, client, "run-lease")

	if _, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: "run-lease", OwnerId: "sdk-2", LeaseDurationMs: 30000,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second owner acquire err = %v, want FailedPrecondition", err)
	}
	renew, err := client.RenewRunLease(ctx, &relayv1.RenewRunLeaseRequest{
		RunId: "run-lease", OwnerId: "sdk-1", FencingToken: token, LeaseDurationMs: 30000,
	})
	if err != nil {
		t.Fatalf("RenewRunLease: %v", err)
	}
	if renew.GetLeaseExpiresAtUnixMs() == 0 {
		t.Fatalf("renew = %+v, want expiry", renew)
	}
	if _, err := client.ReleaseRunLease(ctx, &relayv1.ReleaseRunLeaseRequest{
		RunId: "run-lease", OwnerId: "sdk-1", FencingToken: token,
	}); err != nil {
		t.Fatalf("ReleaseRunLease: %v", err)
	}
	// The released owner's token no longer appends.
	_, err = client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header: header("run-lease", "run-lease:0", "step", token), OutputJson: []byte(`1`),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("append after release err = %v, want FailedPrecondition", err)
	}
	// A new owner acquires with a higher token and can append.
	lease, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
		RunId: "run-lease", OwnerId: "sdk-2",
	})
	if err != nil {
		t.Fatalf("re-acquire: %v", err)
	}
	if lease.GetFencingToken() <= token {
		t.Fatalf("new token %d, want > %d", lease.GetFencingToken(), token)
	}
	if _, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header:     header("run-lease", "run-lease:0", "step", lease.GetFencingToken()),
		OutputJson: []byte(`1`),
	}); err != nil {
		t.Fatalf("append with new token: %v", err)
	}
}

// TestErrorMapping pins the DESIGN.md error mapping.
func TestErrorMapping(t *testing.T) {
	client, _ := newClient(t)
	ctx := context.Background()
	token := startRun(t, client, "run-err")

	cases := []struct {
		name string
		call func() error
		code codes.Code
	}{
		{"unknown run", func() error {
			_, err := client.GetRun(ctx, &relayv1.GetRunRequest{RunId: "nope"})
			return err
		}, codes.NotFound},
		{"journal of unknown run", func() error {
			_, err := client.GetJournal(ctx, &relayv1.GetJournalRequest{RunId: "nope", AfterSeq: -1})
			return err
		}, codes.NotFound},
		{"intent for unknown run", func() error {
			_, err := client.AppendToolIntent(ctx, &relayv1.AppendToolIntentRequest{
				Header: header("nope", "nope:0", "send_email", 0), ToolName: "send_email",
				IdempotencyKey: "k", ArgumentsJson: []byte(`{}`),
			})
			return err
		}, codes.NotFound},
		{"stale fencing token", func() error {
			_, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
				Header: header("run-err", "run-err:0", "step", token+99), OutputJson: []byte(`1`),
			})
			return err
		}, codes.FailedPrecondition},
		{"outcome without intent", func() error {
			_, err := client.AppendToolOutcome(ctx, &relayv1.AppendToolOutcomeRequest{
				Header:         header("run-err", "run-err:9", "send_email", token),
				IdempotencyKey: "never-journaled", Status: relayv1.ToolOutcomeStatus_SUCCEEDED,
				ResultJson: []byte(`{}`),
			})
			return err
		}, codes.FailedPrecondition},
		{"unspecified outcome status", func() error {
			_, err := client.AppendToolOutcome(ctx, &relayv1.AppendToolOutcomeRequest{
				Header:         header("run-err", "run-err:0", "send_email", token),
				IdempotencyKey: "k", ResultJson: []byte(`{}`),
			})
			return err
		}, codes.InvalidArgument},
		{"missing tool name", func() error {
			_, err := client.AppendToolIntent(ctx, &relayv1.AppendToolIntentRequest{
				Header:         header("run-err", "run-err:0", "send_email", token),
				IdempotencyKey: "k", ArgumentsJson: []byte(`{}`),
			})
			return err
		}, codes.InvalidArgument},
		{"invalid arguments JSON", func() error {
			_, err := client.AppendToolIntent(ctx, &relayv1.AppendToolIntentRequest{
				Header: header("run-err", "run-err:0", "send_email", token), ToolName: "send_email",
				IdempotencyKey: "k", ArgumentsJson: []byte(`{not json`),
			})
			return err
		}, codes.InvalidArgument},
		{"oversized arguments", func() error {
			big := []byte(fmt.Sprintf(`{"body":%q}`, strings.Repeat("x", journal.MaxPayloadBytes)))
			_, err := client.AppendToolIntent(ctx, &relayv1.AppendToolIntentRequest{
				Header: header("run-err", "run-err:0", "send_email", token), ToolName: "send_email",
				IdempotencyKey: "k-big", ArgumentsJson: big,
			})
			return err
		}, codes.ResourceExhausted},
		{"negative page size", func() error {
			_, err := client.GetJournal(ctx, &relayv1.GetJournalRequest{
				RunId: "run-err", AfterSeq: -1, PageSize: -1,
			})
			return err
		}, codes.InvalidArgument},
		{"lease too long", func() error {
			_, err := client.AcquireRunLease(ctx, &relayv1.AcquireRunLeaseRequest{
				RunId: "run-err", OwnerId: "sdk-1", LeaseDurationMs: 60 * 60 * 1000,
			})
			return err
		}, codes.InvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); status.Code(err) != tc.code {
				t.Fatalf("err = %v (code %v), want code %v", err, status.Code(err), tc.code)
			}
		})
	}

	// Divergence: same step, different input hash.
	h1 := header("run-err", "run-err:1", "step", token)
	h1.InputHash = "hash-a"
	if _, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header: h1, OutputJson: []byte(`1`),
	}); err != nil {
		t.Fatalf("first step append: %v", err)
	}
	h2 := header("run-err", "run-err:1", "step", token)
	h2.InputHash = "hash-b"
	_, err := client.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header: h2, OutputJson: []byte(`1`),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("divergent append err = %v, want FailedPrecondition", err)
	}
}

// TestConcurrentDuplicateIntents: many SDK retries of the same
// intent at once store exactly one record; exactly one caller sees
// deduplicated=false and every caller gets the same seq.
func TestConcurrentDuplicateIntents(t *testing.T) {
	client, _ := newClient(t)
	ctx := context.Background()
	token := startRun(t, client, "run-concurrent")

	req := &relayv1.AppendToolIntentRequest{
		Header:         header("run-concurrent", "run-concurrent:0", "send_email", token),
		ToolCallId:     "run-concurrent:0/tool/0",
		ToolName:       "send_email",
		IdempotencyKey: journal.DeriveIdempotencyKey("run-concurrent", "run-concurrent:0/tool/0", "send_email", 0),
		ArgumentsJson:  []byte(`{"to":"a@example.com"}`),
	}
	const callers = 16
	var wg sync.WaitGroup
	results := make([]*relayv1.AppendResponse, callers)
	errs := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = client.AppendToolIntent(ctx, req)
		}()
	}
	wg.Wait()

	stored := 0
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if results[i].GetStoredRecord().GetSeq() != 1 {
			t.Fatalf("caller %d seq = %d, want 1", i, results[i].GetStoredRecord().GetSeq())
		}
		if !results[i].GetDeduplicated() {
			stored++
		}
	}
	if stored != 1 {
		t.Fatalf("%d callers stored the intent, want exactly 1", stored)
	}
	run, err := client.GetRun(ctx, &relayv1.GetRunRequest{RunId: "run-concurrent"})
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.GetJournalLength() != 2 {
		t.Fatalf("journal length = %d, want 2 (RUN_STARTED + one TOOL_INTENT)", run.GetJournalLength())
	}
}
