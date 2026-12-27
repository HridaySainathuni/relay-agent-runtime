// Package coordinator is Relay's gRPC coordinator: the relay.v1
// RelayCoordinator service from DESIGN.md, wrapping a journal store
// behind the JournalStore interface. The store is either the
// single-node BoltDB journal (internal/journal) or a Raft-replicated
// journal node (internal/raftjournal); the RPC surface is identical
// either way, which is the shape DESIGN.md specifies.
//
// Append RPCs are safe to retry: deduplication in the journal store
// returns the stored record, so an intent append whose
// acknowledgement was lost can be retried identically and the SDK
// still executes the tool exactly once under its idempotency key.
// Against a Raft follower, writes and replay reads fail with
// UNAVAILABLE and the leader hint in the error message; there is no
// write forwarding in v1.
//
// Not in this slice: auth and TLS. Per DESIGN.md nothing here is
// safe to expose on an untrusted network; bind to localhost or a
// private network only.
package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator/relayv1"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/metrics"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"

	"go.opentelemetry.io/otel/trace"
)

// DefaultLeaseDuration applies when a lease request carries a zero
// lease_duration_ms.
const DefaultLeaseDuration = 30 * time.Second

// MaxLeaseDuration caps lease_duration_ms. A lease is a liveness
// claim, not a lock for the whole run; renew instead.
const MaxLeaseDuration = 10 * time.Minute

// Journal page bounds for GetJournal: page_size 0 means
// DefaultJournalPageSize, and larger requests are clamped to
// MaxJournalPageSize.
const (
	DefaultJournalPageSize = 100
	MaxJournalPageSize     = 1000
)

// JournalStore is the journal surface the coordinator serves.
// journal.Store (single node) and raftjournal.Node (Raft-replicated,
// leader-only writes and replay reads) both implement it.
type JournalStore interface {
	StartRun(req journal.StartRunRequest) (journal.AppendResult, error)
	Append(rec journal.Record) (journal.AppendResult, error)
	GetRun(runID string) (journal.RunState, error)
	GetJournal(runID string, afterSeq int64, limit int) ([]journal.Record, bool, error)
	AcquireLease(runID, owner string, duration time.Duration) (int64, time.Time, error)
	RenewLease(runID, owner string, token int64, duration time.Duration) (time.Time, error)
	ReleaseLease(runID, owner string, token int64) error
}

// Server implements relayv1.RelayCoordinatorServer over a journal
// store. It is safe for concurrent use; the store serializes writes.
type Server struct {
	relayv1.UnimplementedRelayCoordinatorServer
	store   JournalStore
	health  *health.Server
	metrics *metrics.Metrics
	tracer  *tracing.Tracer

	// traceMu guards traceIDs: run ID to the trace ID persisted in
	// its RUN_STARTED record, cached after first lookup. A fresh
	// server after a restart repopulates it from the journal, which
	// is what keeps a resumed run in its original trace.
	traceMu  sync.Mutex
	traceIDs map[string]string

	// mu guards resumePending: runs whose lease was granted as a
	// resume and that have not committed their first append since
	// the grant, mapped to the grant time. The first committed
	// append observes relay_resume_recovery_seconds and clears the
	// entry. A run that never appends again leaves one entry until
	// its next lease grant overwrites it.
	mu            sync.Mutex
	resumePending map[string]time.Time
}

// New returns a coordinator server wrapping store.
func New(store JournalStore) *Server {
	h := health.NewServer()
	h.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	h.SetServingStatus(relayv1.RelayCoordinator_ServiceDesc.ServiceName,
		grpc_health_v1.HealthCheckResponse_SERVING)
	return &Server{
		store: store, health: h, metrics: metrics.New(),
		tracer: tracing.New(nil), resumePending: map[string]time.Time{},
		traceIDs: map[string]string{},
	}
}

// NewWithTracerProvider is New with spans emitted through tp
// instead of the global provider. Tests pass an in-memory exporter
// provider; relay-coordinator installs the configured exporter as
// the global provider and uses New.
func NewWithTracerProvider(store JournalStore, tp trace.TracerProvider) *Server {
	s := New(store)
	s.tracer = tracing.New(tp)
	return s
}

// traceIDFor returns the run's persisted trace ID, reading
// RUN_STARTED from the journal on first use in this process. An
// empty result (lookup failed, or a run started before trace IDs
// were persisted) falls back to the deterministic derivation in
// the tracing package.
func (s *Server) traceIDFor(runID string) string {
	s.traceMu.Lock()
	id, ok := s.traceIDs[runID]
	s.traceMu.Unlock()
	if ok {
		return id
	}
	records, _, err := s.store.GetJournal(runID, -1, 1)
	if err != nil || len(records) == 0 {
		return ""
	}
	id = records[0].TraceID
	s.traceMu.Lock()
	s.traceIDs[runID] = id
	s.traceMu.Unlock()
	return id
}

// Register registers the coordinator and the standard health service
// on a gRPC server.
func (s *Server) Register(gs *grpc.Server) {
	relayv1.RegisterRelayCoordinatorServer(gs, s)
	grpc_health_v1.RegisterHealthServer(gs, s.health)
}

// MetricsHandler serves the coordinator's Prometheus metrics in
// text exposition format, for mounting on /metrics. The metrics
// count coordinator-observed events only; work that talks to a
// journal store directly is not counted (see internal/metrics).
func (s *Server) MetricsHandler() http.Handler { return s.metrics.Handler() }

// SetServing flips the health status, for shutdown draining.
func (s *Server) SetServing(serving bool) {
	st := grpc_health_v1.HealthCheckResponse_NOT_SERVING
	if serving {
		st = grpc_health_v1.HealthCheckResponse_SERVING
	}
	s.health.SetServingStatus("", st)
	s.health.SetServingStatus(relayv1.RelayCoordinator_ServiceDesc.ServiceName, st)
}

// StartRun creates a run, or returns the existing run for a repeated
// start idempotency key. The returned run_id is the stored run's ID,
// which differs from the request's on a deduplicated retry that
// carried a fresh ID.
func (s *Server) StartRun(ctx context.Context, req *relayv1.StartRunRequest) (*relayv1.StartRunResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	start := time.Now()
	traceID := req.GetTraceId()
	if !tracing.ValidTraceID(traceID) {
		// Persist a derived ID so every later append, in any
		// process lifetime, joins this run's one trace.
		traceID = tracing.DeriveTraceID(req.GetRunId())
	}
	res, err := s.store.StartRun(journal.StartRunRequest{
		RunID:               req.GetRunId(),
		StartIdempotencyKey: req.GetStartIdempotencyKey(),
		AgentName:           req.GetAgentName(),
		CodeVersion:         req.GetCodeVersion(),
		Input:               json.RawMessage(req.GetInputJson()),
		TraceID:             traceID,
	})
	if err != nil {
		return nil, mapError(ctx, err)
	}
	s.metrics.Append(journal.KindRunStarted, res.Deduplicated, time.Since(start))
	// The stored record's trace ID wins: on a deduplicated retry it
	// is the original run's ID, which may differ from this request.
	s.traceMu.Lock()
	s.traceIDs[res.Record.RunID] = res.Record.TraceID
	s.traceMu.Unlock()
	s.tracer.RecordAppend(ctx, res.Record, res.Record.TraceID, res.Deduplicated)
	if !res.Deduplicated {
		s.metrics.RunStarted()
	}
	state, err := s.store.GetRun(res.Record.RunID)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	return &relayv1.StartRunResponse{
		RunId:        res.Record.RunID,
		Deduplicated: res.Deduplicated,
		Status:       runStatus(state.Status),
	}, nil
}

// AcquireRunLease grants run ownership and returns the fencing token
// every append must carry, plus the journal length to replay from.
func (s *Server) AcquireRunLease(ctx context.Context, req *relayv1.AcquireRunLeaseRequest) (*relayv1.AcquireRunLeaseResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	duration, err := leaseDuration(req.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	// Read the prior holder before the grant so the grant can be
	// classified as a resume or takeover. If the read fails the
	// grant below will surface the real error; classification is
	// skipped rather than guessed.
	prior, priorErr := s.store.GetRun(req.GetRunId())
	token, expiresAt, err := s.store.AcquireLease(req.GetRunId(), req.GetOwnerId(), duration)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	state, err := s.store.GetRun(req.GetRunId())
	if err != nil {
		return nil, mapError(ctx, err)
	}
	if priorErr == nil {
		takeover := prior.FencingToken > 0 && prior.LeaseOwner != "" &&
			prior.LeaseOwner != req.GetOwnerId()
		if state.JournalLength > 1 {
			// The journal holds progress beyond RUN_STARTED, so
			// this owner resumes by replay.
			s.metrics.Resume(takeover)
			s.mu.Lock()
			s.resumePending[req.GetRunId()] = time.Now()
			s.mu.Unlock()
		} else if takeover {
			s.metrics.LeaseTakeover()
		}
	}
	return &relayv1.AcquireRunLeaseResponse{
		FencingToken:         token,
		LeaseExpiresAtUnixMs: expiresAt.UnixMilli(),
		JournalLength:        state.JournalLength,
	}, nil
}

// RenewRunLease extends the current owner's lease.
func (s *Server) RenewRunLease(ctx context.Context, req *relayv1.RenewRunLeaseRequest) (*relayv1.RenewRunLeaseResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	duration, err := leaseDuration(req.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	expiresAt, err := s.store.RenewLease(req.GetRunId(), req.GetOwnerId(), req.GetFencingToken(), duration)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	return &relayv1.RenewRunLeaseResponse{LeaseExpiresAtUnixMs: expiresAt.UnixMilli()}, nil
}

// ReleaseRunLease gives up run ownership. Appends are rejected until
// a new lease is granted with a higher fencing token.
func (s *Server) ReleaseRunLease(ctx context.Context, req *relayv1.ReleaseRunLeaseRequest) (*relayv1.ReleaseRunLeaseResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := s.store.ReleaseLease(req.GetRunId(), req.GetOwnerId(), req.GetFencingToken()); err != nil {
		return nil, mapError(ctx, err)
	}
	return &relayv1.ReleaseRunLeaseResponse{}, nil
}

// GetJournal returns one page of a run's journal in seq order, for
// replay. after_seq is an exclusive lower bound; -1 reads from the
// start. next_after_seq is the after_seq for the following page.
func (s *Server) GetJournal(ctx context.Context, req *relayv1.GetJournalRequest) (*relayv1.GetJournalResponse, error) {
	if req == nil || req.GetRunId() == "" {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	if req.GetAfterSeq() < -1 {
		return nil, status.Error(codes.InvalidArgument, "after_seq must be -1 or greater")
	}
	pageSize := int(req.GetPageSize())
	if pageSize < 0 {
		return nil, status.Error(codes.InvalidArgument, "page_size must not be negative")
	}
	if pageSize == 0 {
		pageSize = DefaultJournalPageSize
	}
	if pageSize > MaxJournalPageSize {
		pageSize = MaxJournalPageSize
	}
	records, hasMore, err := s.store.GetJournal(req.GetRunId(), req.GetAfterSeq(), pageSize)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	resp := &relayv1.GetJournalResponse{
		NextAfterSeq: req.GetAfterSeq(),
		HasMore:      hasMore,
	}
	for _, rec := range records {
		resp.Records = append(resp.Records, recordToProto(rec))
		resp.NextAfterSeq = rec.Seq
	}
	return resp, nil
}

// GetRun returns a run's status, journal length, and lease holder.
func (s *Server) GetRun(ctx context.Context, req *relayv1.GetRunRequest) (*relayv1.GetRunResponse, error) {
	if req == nil || req.GetRunId() == "" {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	state, err := s.store.GetRun(req.GetRunId())
	if err != nil {
		return nil, mapError(ctx, err)
	}
	return &relayv1.GetRunResponse{
		RunId:         state.RunID,
		Status:        runStatus(state.Status),
		JournalLength: state.JournalLength,
		LeaseOwnerId:  state.LeaseOwner,
		FencingToken:  state.FencingToken,
	}, nil
}

// AppendStepCompleted journals a pure step's output.
func (s *Server) AppendStepCompleted(ctx context.Context, req *relayv1.AppendStepCompletedRequest) (*relayv1.AppendResponse, error) {
	payload, err := marshalPayload(map[string]any{"output": rawOrNull(req.GetOutputJson())})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindStepCompleted, "", payload)
}

// AppendStepFailed journals a step failure for one attempt.
func (s *Server) AppendStepFailed(ctx context.Context, req *relayv1.AppendStepFailedRequest) (*relayv1.AppendResponse, error) {
	payload, err := marshalPayload(map[string]any{
		"error_type":    req.GetErrorType(),
		"error_message": req.GetErrorMessage(),
		"retryable":     req.GetRetryable(),
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindStepFailed, "", payload)
}

// AppendToolIntent journals a tool intent. This must commit before
// the SDK executes the tool; a deduplicated response means the
// intent was already journaled and the stored record is returned.
func (s *Server) AppendToolIntent(ctx context.Context, req *relayv1.AppendToolIntentRequest) (*relayv1.AppendResponse, error) {
	if req.GetToolName() == "" {
		return nil, status.Error(codes.InvalidArgument, "tool_name is required")
	}
	if req.GetEffectEpoch() < 0 {
		return nil, status.Error(codes.InvalidArgument, "effect_epoch must not be negative")
	}
	header, err := intentHeader(req.GetHeader(), req.GetArgumentsJson())
	if err != nil {
		return nil, err
	}
	payload, err := marshalPayload(map[string]any{
		"tool_call_id":     req.GetToolCallId(),
		"tool_name":        req.GetToolName(),
		"effect_epoch":     req.GetEffectEpoch(),
		"arguments":        rawOrNull(req.GetArgumentsJson()),
		"idempotency_mode": req.GetIdempotencyMode().String(),
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, header, journal.KindToolIntent, req.GetIdempotencyKey(), payload)
}

// AppendToolOutcome journals a tool outcome against its intent.
// Status must be SUCCEEDED or FAILED_NO_EFFECT; a timeout is an
// unknown outcome and is never recorded here.
func (s *Server) AppendToolOutcome(ctx context.Context, req *relayv1.AppendToolOutcomeRequest) (*relayv1.AppendResponse, error) {
	var outcomeStatus string
	switch req.GetStatus() {
	case relayv1.ToolOutcomeStatus_SUCCEEDED:
		outcomeStatus = journal.OutcomeSucceeded
	case relayv1.ToolOutcomeStatus_FAILED_NO_EFFECT:
		outcomeStatus = journal.OutcomeFailedNoEffect
	default:
		return nil, status.Error(codes.InvalidArgument,
			"status must be SUCCEEDED or FAILED_NO_EFFECT")
	}
	payload, err := marshalPayload(map[string]any{
		"status":        outcomeStatus,
		"tool_call_id":  req.GetToolCallId(),
		"result":        rawOrNull(req.GetResultJson()),
		"error_type":    req.GetErrorType(),
		"error_message": req.GetErrorMessage(),
		"reconciled":    req.GetReconciled(),
	})
	if err != nil {
		return nil, err
	}
	resp, err := s.append(ctx, req.GetHeader(), journal.KindToolOutcome, req.GetIdempotencyKey(), payload)
	if err == nil && !resp.GetDeduplicated() && req.GetReconciled() {
		s.metrics.ReconciledOutcome()
	}
	return resp, err
}

// AppendLLMIntent journals an LLM call intent before the provider
// request is sent. The header input_hash defaults to request_hash.
func (s *Server) AppendLLMIntent(ctx context.Context, req *relayv1.AppendLLMIntentRequest) (*relayv1.AppendResponse, error) {
	header := req.GetHeader()
	if header != nil && header.GetInputHash() == "" && req.GetRequestHash() != "" {
		clone := proto.Clone(header).(*relayv1.AppendHeader)
		clone.InputHash = req.GetRequestHash()
		header = clone
	}
	header, err := intentHeader(header, req.GetRequestJson())
	if err != nil {
		return nil, err
	}
	payload, err := marshalPayload(map[string]any{
		"provider":     req.GetProvider(),
		"model":        req.GetModel(),
		"request_hash": req.GetRequestHash(),
		"request":      rawOrNull(req.GetRequestJson()),
		"effect_epoch": 0,
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, header, journal.KindLLMIntent, req.GetIdempotencyKey(), payload)
}

// AppendLLMCompleted journals the full LLM response before it
// reaches agent code, pinning the run to one path.
func (s *Server) AppendLLMCompleted(ctx context.Context, req *relayv1.AppendLLMCompletedRequest) (*relayv1.AppendResponse, error) {
	if req.GetPromptTokens() < 0 || req.GetCompletionTokens() < 0 || req.GetLatencyMs() < 0 {
		return nil, status.Error(codes.InvalidArgument,
			"token counts and latency_ms must not be negative")
	}
	payload, err := marshalPayload(map[string]any{
		"response":            rawOrNull(req.GetResponseJson()),
		"provider_request_id": req.GetProviderRequestId(),
		"latency_ms":          req.GetLatencyMs(),
		"usage": map[string]int64{
			"prompt_tokens":     req.GetPromptTokens(),
			"completion_tokens": req.GetCompletionTokens(),
			"total_tokens":      req.GetPromptTokens() + req.GetCompletionTokens(),
		},
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindLLMCompleted, req.GetIdempotencyKey(), payload)
}

// CompleteRun journals RUN_COMPLETED, a terminal record.
func (s *Server) CompleteRun(ctx context.Context, req *relayv1.CompleteRunRequest) (*relayv1.AppendResponse, error) {
	payload, err := marshalPayload(map[string]any{"output": rawOrNull(req.GetOutputJson())})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindRunCompleted, "", payload)
}

// FailRun journals RUN_FAILED, a terminal record.
func (s *Server) FailRun(ctx context.Context, req *relayv1.FailRunRequest) (*relayv1.AppendResponse, error) {
	payload, err := marshalPayload(map[string]any{
		"error_type":    req.GetErrorType(),
		"error_message": req.GetErrorMessage(),
		"last_step_id":  req.GetLastStepId(),
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindRunFailed, "", payload)
}

// HaltRun journals RUN_HALTED, a terminal record, for example when
// an intent cannot be reconciled and an operator must decide.
func (s *Server) HaltRun(ctx context.Context, req *relayv1.HaltRunRequest) (*relayv1.AppendResponse, error) {
	payload, err := marshalPayload(map[string]any{
		"reason": req.GetReason(),
		"detail": req.GetDetail(),
	})
	if err != nil {
		return nil, err
	}
	return s.append(ctx, req.GetHeader(), journal.KindRunHalted, "", payload)
}

// append is the shared path for every journal append RPC.
func (s *Server) append(ctx context.Context, header *relayv1.AppendHeader, kind journal.Kind, idempotencyKey string, payload json.RawMessage) (*relayv1.AppendResponse, error) {
	if header == nil || header.GetRunId() == "" {
		return nil, status.Error(codes.InvalidArgument, "header.run_id is required")
	}
	if header.GetAttempt() < 0 {
		return nil, status.Error(codes.InvalidArgument, "header.attempt must not be negative")
	}
	start := time.Now()
	traceID := header.GetTraceId()
	if !tracing.ValidTraceID(traceID) {
		traceID = s.traceIDFor(header.GetRunId())
	}
	res, err := s.store.Append(journal.Record{
		RunID:          header.GetRunId(),
		StepID:         header.GetStepId(),
		ParentStepID:   header.GetParentStepId(),
		Kind:           kind,
		Attempt:        int(header.GetAttempt()),
		Name:           header.GetName(),
		InputHash:      header.GetInputHash(),
		IdempotencyKey: idempotencyKey,
		FencingToken:   header.GetFencingToken(),
		TraceID:        traceID,
		SpanID:         header.GetSpanId(),
		Payload:        payload,
	})
	if err != nil {
		return nil, mapError(ctx, err)
	}
	s.metrics.Append(kind, res.Deduplicated, time.Since(start))
	s.tracer.RecordAppend(ctx, res.Record, traceID, res.Deduplicated)
	if !res.Deduplicated {
		switch kind {
		case journal.KindStepCompleted:
			s.metrics.Step(metrics.StepCompleted)
		case journal.KindStepFailed:
			s.metrics.Step(metrics.StepFailed)
		case journal.KindRunCompleted:
			s.metrics.RunTerminal(journal.RunStatusCompleted)
		case journal.KindRunFailed:
			s.metrics.RunTerminal(journal.RunStatusFailed)
		case journal.KindRunHalted:
			s.metrics.RunTerminal(journal.RunStatusHalted)
		}
		s.mu.Lock()
		if grantedAt, ok := s.resumePending[header.GetRunId()]; ok {
			delete(s.resumePending, header.GetRunId())
			s.mu.Unlock()
			s.metrics.ObserveResumeRecovery(time.Since(grantedAt))
		} else {
			s.mu.Unlock()
		}
	}
	return &relayv1.AppendResponse{
		StoredRecord: recordToProto(res.Record),
		Deduplicated: res.Deduplicated,
	}, nil
}

// intentHeader fills header.input_hash from the intent arguments
// when the caller left it empty, so the journal's divergence check
// always has a hash to pin. A caller-supplied hash is kept as-is.
func intentHeader(header *relayv1.AppendHeader, arguments []byte) (*relayv1.AppendHeader, error) {
	if header == nil || header.GetInputHash() != "" {
		return header, nil
	}
	if len(arguments) == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"header.input_hash is required when no arguments are supplied")
	}
	hash, err := journal.HashInput(json.RawMessage(arguments))
	if err != nil {
		return nil, mapError(context.Background(), err)
	}
	clone := proto.Clone(header).(*relayv1.AppendHeader)
	clone.InputHash = hash
	return clone, nil
}

func leaseDuration(ms int64) (time.Duration, error) {
	if ms < 0 {
		return 0, status.Error(codes.InvalidArgument, "lease_duration_ms must not be negative")
	}
	if ms == 0 {
		return DefaultLeaseDuration, nil
	}
	d := time.Duration(ms) * time.Millisecond
	if d > MaxLeaseDuration {
		return 0, status.Errorf(codes.InvalidArgument,
			"lease_duration_ms exceeds maximum %d", MaxLeaseDuration.Milliseconds())
	}
	return d, nil
}

func rawOrNull(raw []byte) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("null")
	}
	return json.RawMessage(raw)
}

func marshalPayload(v any) (json.RawMessage, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		// The only way here is invalid caller JSON inside a
		// json.RawMessage field.
		return nil, status.Errorf(codes.InvalidArgument, "payload is not valid JSON: %v", err)
	}
	return raw, nil
}

func recordToProto(rec journal.Record) *relayv1.Record {
	return &relayv1.Record{
		SchemaVersion:   int32(rec.SchemaVersion),
		RunId:           rec.RunID,
		Seq:             rec.Seq,
		StepId:          rec.StepID,
		ParentStepId:    rec.ParentStepID,
		Kind:            recordKind(rec.Kind),
		Attempt:         int32(rec.Attempt),
		Name:            rec.Name,
		InputHash:       rec.InputHash,
		IdempotencyKey:  rec.IdempotencyKey,
		FencingToken:    rec.FencingToken,
		TraceId:         rec.TraceID,
		SpanId:          rec.SpanID,
		CreatedAtUnixMs: rec.CreatedAt.UnixMilli(),
		PayloadJson:     []byte(rec.Payload),
	}
}

func recordKind(kind journal.Kind) relayv1.RecordKind {
	switch kind {
	case journal.KindRunStarted:
		return relayv1.RecordKind_RUN_STARTED
	case journal.KindStepCompleted:
		return relayv1.RecordKind_STEP_COMPLETED
	case journal.KindStepFailed:
		return relayv1.RecordKind_STEP_FAILED
	case journal.KindToolIntent:
		return relayv1.RecordKind_TOOL_INTENT
	case journal.KindToolOutcome:
		return relayv1.RecordKind_TOOL_OUTCOME
	case journal.KindLLMIntent:
		return relayv1.RecordKind_LLM_INTENT
	case journal.KindLLMCompleted:
		return relayv1.RecordKind_LLM_COMPLETED
	case journal.KindRunCompleted:
		return relayv1.RecordKind_RUN_COMPLETED
	case journal.KindRunFailed:
		return relayv1.RecordKind_RUN_FAILED
	case journal.KindRunHalted:
		return relayv1.RecordKind_RUN_HALTED
	}
	return relayv1.RecordKind_RECORD_KIND_UNSPECIFIED
}

func runStatus(s journal.RunStatus) relayv1.RunStatus {
	switch s {
	case journal.RunStatusRunning:
		return relayv1.RunStatus_RUNNING
	case journal.RunStatusCompleted:
		return relayv1.RunStatus_COMPLETED
	case journal.RunStatusFailed:
		return relayv1.RunStatus_FAILED
	case journal.RunStatusHalted:
		return relayv1.RunStatus_HALTED
	}
	return relayv1.RunStatus_RUN_STATUS_UNSPECIFIED
}

// mapError maps journal errors to gRPC codes per DESIGN.md:
// FAILED_PRECONDITION for divergence and stale fencing token,
// NOT_FOUND for an unknown run, RESOURCE_EXHAUSTED for a payload
// over the size cap, INVALID_ARGUMENT for a malformed record, and
// UNAVAILABLE for not-leader, with the leader hint in the message.
func mapError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return status.Error(codes.DeadlineExceeded, ctxErr.Error())
		}
		return status.Error(codes.Canceled, ctxErr.Error())
	}
	switch {
	case errors.Is(err, journal.ErrNotLeader):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, journal.ErrRunNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, journal.ErrPayloadTooLarge):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, journal.ErrInvalidRecord):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, journal.ErrDivergence),
		errors.Is(err, journal.ErrStaleFencingToken),
		errors.Is(err, journal.ErrRunTerminal),
		errors.Is(err, journal.ErrRunExists),
		errors.Is(err, journal.ErrNoIntent),
		errors.Is(err, journal.ErrOutcomeConflict),
		errors.Is(err, journal.ErrIdempotencyConflict),
		errors.Is(err, journal.ErrLeaseHeld):
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Error(codes.Internal, fmt.Sprintf("coordinator: %v", err))
}
