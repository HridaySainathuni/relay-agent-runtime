// Package demo is Relay's 20-step demo agent and the single-node
// resume driver that runs it against internal/journal.
//
// The agent is a research task: plan, gather mock sources, summarize
// and draft with recorded LLM responses, then send the report through
// a mock email tool. Step 19, send_email, is the one side effect.
//
// Resume is the point. Every step is journaled before the run moves
// on (pure steps after execution, LLM and tool steps with an intent
// record before execution, per DESIGN.md). Re-running Run with the
// same run ID after a crash replays journaled outputs instead of
// re-executing them: recorded LLM responses are not re-called, and
// the email effect happens exactly once because the intent is
// journaled before the send and an intent with no outcome is
// reconciled by idempotency key before any re-execution.
//
// The runner sits on the Store interface below, so the same demo
// run executes against the single-node journal or a Raft-replicated
// journal node (internal/raftjournal) with no code change. The
// chaos bench in bench/chaos uses that to kill the Raft leader
// mid-run and resume the same run on the new leader.
//
// Tracing is one OpenTelemetry trace per run, across restarts,
// under the same identity rules the coordinator uses
// (internal/tracing): the trace ID is derived from the run ID and
// persisted on RUN_STARTED, and a resume reads the stored ID back,
// so every lifetime's spans share one trace ID. Each lifetime
// exports a relay.run.lifetime segment span, a relay.step span per
// step, and a relay.llm or relay.tool child span for LLM and tool
// steps, replayed steps included with relay.replay=true and no
// execution behind them. Journal records carry the trace ID and
// the span ID of the step that wrote them. The coordinator emits
// its own spans from journal appends for runs that go through it;
// a demo run talks to the store directly, so these are its spans.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"
)

// AgentName is journaled in RUN_STARTED.
const AgentName = "relay-demo-research-agent"

// CodeVersion is journaled in RUN_STARTED. A resume under different
// step definitions is caught by per-step name and input-hash checks,
// not by this string.
const CodeVersion = "demo-v1"

// leaseOwner is constant across process lifetimes on purpose: the
// journal lets the same owner re-acquire, fencing its previous
// (crashed) incarnation with a higher token. A different owner would
// have to wait out the lease.
const leaseOwner = "demo-agent"

const leaseDuration = 30 * time.Second

// ErrSimulatedCrash is returned when a crash-injection option fires.
// The journal and the outbox are left exactly as a real process
// death would leave them: committed records stay, the lease is not
// released, and no outcome is written for an in-flight effect.
var ErrSimulatedCrash = errors.New("demo: simulated crash")

type stepKind int

const (
	stepPure stepKind = iota
	stepLLM
	stepTool
)

type stepDef struct {
	name string
	kind stepKind
}

// Steps is the demo agent's program: 20 steps, in order. Step IDs
// are run_id + ":" + ordinal, deterministic across replays per
// DESIGN.md. Eleven steps are recorded LLM calls, eight are pure,
// and the last is the mock email side effect.
var Steps = []stepDef{
	{"plan_research", stepLLM},
	{"extract_questions", stepPure},
	{"search_sources_1", stepPure},
	{"search_sources_2", stepPure},
	{"rank_sources", stepPure},
	{"fetch_source_a", stepPure},
	{"fetch_source_b", stepPure},
	{"fetch_source_c", stepPure},
	{"summarize_a", stepLLM},
	{"summarize_b", stepLLM},
	{"summarize_c", stepLLM},
	{"cross_check_claims", stepLLM},
	{"outline_report", stepLLM},
	{"draft_intro", stepLLM},
	{"draft_body", stepLLM},
	{"draft_conclusion", stepLLM},
	{"fact_check", stepLLM},
	{"revise_report", stepLLM},
	{"compose_email", stepPure},
	{"send_email", stepTool},
}

// StepNames returns the 20 step names in order.
func StepNames() []string {
	names := make([]string, len(Steps))
	for i, s := range Steps {
		names[i] = s.name
	}
	return names
}

// LLMStepCount is how many of the 20 steps are recorded LLM calls.
func LLMStepCount() int {
	n := 0
	for _, s := range Steps {
		if s.kind == stepLLM {
			n++
		}
	}
	return n
}

// LLMStepNames returns the recorded-LLM step names in order. The
// chaos bench uses it for token accounting: a step in this list
// whose LLM_COMPLETED record committed before a crash must not be
// called again on resume.
func LLMStepNames() []string {
	var names []string
	for _, s := range Steps {
		if s.kind == stepLLM {
			names = append(names, s.name)
		}
	}
	return names
}

// Store is the journal surface the demo runner needs.
// journal.Store (single node) and raftjournal.Node
// (Raft-replicated, leader-only writes and replay reads) both
// implement it.
type Store interface {
	StartRun(req journal.StartRunRequest) (journal.AppendResult, error)
	Append(rec journal.Record) (journal.AppendResult, error)
	GetRun(runID string) (journal.RunState, error)
	StepState(runID, stepID string) (journal.StepState, error)
	AcquireLease(runID, owner string, duration time.Duration) (int64, time.Time, error)
	ReleaseLease(runID, owner string, token int64) error
}

// Options controls one Run invocation (one process lifetime).
type Options struct {
	// RunID identifies the run. Resuming means calling Run again
	// with the same RunID, topic, and recipient.
	RunID string
	Topic string
	To    string
	// CrashAfterStep, when >= 0, simulates process death right
	// after that step's journal record commits. -1 disables it.
	CrashAfterStep int
	// CrashAfterEmailEffect simulates the worst crash window: the
	// mock email send has happened but TOOL_OUTCOME has not been
	// journaled. Resume must reconcile by idempotency key and must
	// not send a second email.
	CrashAfterEmailEffect bool
	// TracerProvider receives this lifetime's spans. Nil means a
	// no-op provider: spans are not exported, but the run's trace
	// ID is still journaled and returned, so a later lifetime with
	// a provider joins the same trace.
	TracerProvider trace.TracerProvider
}

// Result reports what one invocation did.
type Result struct {
	RunID string
	// TraceID is the run's OpenTelemetry trace ID, the same on
	// every lifetime of the run.
	TraceID string
	// Executed lists steps this invocation actually ran.
	Executed []string
	// Replayed lists steps whose journaled output was reused
	// without execution. No LLM call and no tool call happens for
	// a replayed step.
	Replayed []string
	// Reconciled is true when a pending email intent was resolved
	// by idempotency-key lookup on resume.
	Reconciled bool
	// Email is the send receipt, once step 19 has resolved.
	Email *EmailReceipt
	// Output is the final step output.
	Output string
	// JournalLength is the run's record count after this invocation.
	JournalLength int64
}

type runner struct {
	store      Store
	llm        *RecordedLLM
	email      EmailSender
	opts       Options
	token      int64
	tracer     trace.Tracer
	traceID    string
	rootSpanID string
}

// Run executes or resumes the demo agent. It is safe to call again
// with the same Options.RunID after ErrSimulatedCrash (or a real
// crash): journaled steps replay, a pending email intent reconciles
// by key, and the run completes with exactly one email effect.
//
// Changing Topic or To under the same RunID after steps have
// journaled is divergence: the recomputed input hash will not match
// the journal and Run fails without executing further steps.
func Run(store Store, llm *RecordedLLM, email EmailSender, opts Options) (Result, error) {
	if opts.RunID == "" || opts.Topic == "" || opts.To == "" {
		return Result{}, fmt.Errorf("demo: run ID, topic, and recipient are required")
	}
	if opts.CrashAfterStep < -1 || opts.CrashAfterStep >= len(Steps) {
		return Result{}, fmt.Errorf("demo: crash-after-step %d out of range", opts.CrashAfterStep)
	}
	input, err := json.Marshal(map[string]string{"topic": opts.Topic, "to": opts.To})
	if err != nil {
		return Result{}, err
	}
	// Same identity rule as the coordinator: the trace ID is
	// derived from the run ID and persisted on RUN_STARTED. A
	// deduplicated start returns the stored record, and its trace
	// ID is the identity from here on, which is what keeps one
	// trace per run across restarts.
	start, err := store.StartRun(journal.StartRunRequest{
		RunID:               opts.RunID,
		StartIdempotencyKey: "demo-start:" + opts.RunID,
		AgentName:           AgentName,
		CodeVersion:         CodeVersion,
		Input:               input,
		TraceID:             tracing.DeriveTraceID(opts.RunID),
		SpanID:              tracing.RootSpanID(opts.RunID),
	})
	if err != nil {
		return Result{}, err
	}
	// A deduplicated start returns the stored run; its ID is the
	// identity from here on.
	opts.RunID = start.Record.RunID
	traceID := start.Record.TraceID
	if !tracing.ValidTraceID(traceID) {
		// Run started before trace IDs were journaled, or with a
		// malformed one: derive, matching the coordinator.
		traceID = tracing.DeriveTraceID(opts.RunID)
	}
	rootSpanID := tracing.RootSpanID(opts.RunID)
	provider := opts.TracerProvider
	if provider == nil {
		provider = noop.NewTracerProvider()
	}
	tracer := provider.Tracer("github.com/HridaySainathuni/relay-agent-runtime/internal/demo")
	rootCtx := tracing.RunContext(context.Background(), opts.RunID, traceID)
	// One relay.run.lifetime segment span per process lifetime,
	// parented to the run root identity. A real process death
	// loses this span if it has not ended; step spans that already
	// ended are exported by a synchronous processor before the
	// crash point.
	ctx, runSpan := tracer.Start(rootCtx, "relay.run.lifetime", trace.WithAttributes(
		attribute.String("relay.run_id", opts.RunID),
		attribute.String("relay.name", AgentName),
		attribute.Bool("relay.resumed", start.Deduplicated),
	))
	result := Result{RunID: opts.RunID, TraceID: traceID}
	finish := func(err error) (Result, error) {
		runSpan.SetAttributes(
			attribute.Int("relay.steps_executed", len(result.Executed)),
			attribute.Int("relay.steps_replayed", len(result.Replayed)),
		)
		if err != nil {
			runSpan.RecordError(err)
			runSpan.SetStatus(codes.Error, err.Error())
		}
		runSpan.End()
		return result, err
	}

	token, _, err := store.AcquireLease(opts.RunID, leaseOwner, leaseDuration)
	if err != nil {
		return finish(err)
	}
	r := &runner{
		store: store, llm: llm, email: email, opts: opts, token: token,
		tracer: tracer, traceID: traceID, rootSpanID: rootSpanID,
	}
	result, err = r.run(ctx)
	result.TraceID = traceID
	if err != nil {
		// Crash or failure: leave the lease in place, as a dead
		// process would. The next invocation re-acquires as the
		// same owner and fences this incarnation.
		return finish(err)
	}
	if err := store.ReleaseLease(opts.RunID, leaseOwner, token); err != nil {
		return finish(err)
	}
	return finish(nil)
}

func (r *runner) run(ctx context.Context) (Result, error) {
	result := Result{RunID: r.opts.RunID}
	prev := r.opts.Topic
	for i, def := range Steps {
		output, executed, err := r.runStep(ctx, i, def, prev, &result)
		if err != nil {
			return result, err
		}
		if executed {
			result.Executed = append(result.Executed, def.name)
		} else {
			result.Replayed = append(result.Replayed, def.name)
		}
		prev = output
		if r.opts.CrashAfterStep == i {
			return result, fmt.Errorf("%w after step %d (%s)", ErrSimulatedCrash, i, def.name)
		}
	}
	result.Output = prev
	payload, err := json.Marshal(map[string]any{
		"output":           prev,
		"email_message_id": result.Email.MessageID,
		"steps":            len(Steps),
	})
	if err != nil {
		return result, err
	}
	if _, err := r.append(ctx, journal.Record{
		Kind:    journal.KindRunCompleted,
		Name:    AgentName,
		Payload: payload,
	}); err != nil {
		return result, err
	}
	state, err := r.store.GetRun(r.opts.RunID)
	if err != nil {
		return result, err
	}
	result.JournalLength = state.JournalLength
	return result, nil
}

// append stamps the record with the run's trace ID and the span ID
// of the span that wrote it, so a journal record and its span can
// be joined in either direction.
func (r *runner) append(ctx context.Context, rec journal.Record) (journal.AppendResult, error) {
	rec.RunID = r.opts.RunID
	rec.FencingToken = r.token
	rec.TraceID = r.traceID
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		rec.SpanID = sc.SpanID().String()
	} else {
		rec.SpanID = r.rootSpanID
	}
	return r.store.Append(rec)
}

func stepKindName(kind stepKind) string {
	switch kind {
	case stepLLM:
		return "llm"
	case stepTool:
		return "tool"
	default:
		return "pure"
	}
}

// stepInput is the value hashed for divergence checks. It chains the
// previous step's output, so any change upstream changes every
// downstream hash and is caught at the first journaled step it
// reaches.
func (r *runner) stepInput(def stepDef, prev string) (json.RawMessage, string, error) {
	raw, err := json.Marshal(map[string]string{
		"step":  def.name,
		"topic": r.opts.Topic,
		"to":    r.opts.To,
		"prev":  prev,
	})
	if err != nil {
		return nil, "", err
	}
	hash, err := journal.HashInput(raw)
	return raw, hash, err
}

func (r *runner) runStep(ctx context.Context, ordinal int, def stepDef, prev string, result *Result) (output string, executed bool, err error) {
	ctx, span := r.tracer.Start(ctx, "relay.step", trace.WithAttributes(
		attribute.String("relay.run_id", r.opts.RunID),
		attribute.String("relay.step_id", fmt.Sprintf("%s:%d", r.opts.RunID, ordinal)),
		attribute.String("relay.name", def.name),
		attribute.Int("relay.step_ordinal", ordinal),
		attribute.String("relay.step_kind", stepKindName(def.kind)),
	))
	defer func() {
		span.SetAttributes(
			attribute.Bool("relay.replay", err == nil && !executed),
			attribute.Bool("relay.executed", executed),
		)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	stepID := fmt.Sprintf("%s:%d", r.opts.RunID, ordinal)
	_, inputHash, err := r.stepInput(def, prev)
	if err != nil {
		return "", false, err
	}
	state, err := r.store.StepState(r.opts.RunID, stepID)
	if err != nil {
		return "", false, err
	}
	if state.Name != "" && state.Name != def.name {
		return "", false, fmt.Errorf("%w: step %s journaled as %q, program says %q",
			journal.ErrDivergence, stepID, state.Name, def.name)
	}
	if state.InputHash != "" && state.InputHash != inputHash {
		return "", false, fmt.Errorf("%w: step %s input changed under a live run",
			journal.ErrDivergence, stepID)
	}
	switch def.kind {
	case stepPure:
		return r.runPureStep(ctx, stepID, def, prev, inputHash, state)
	case stepLLM:
		return r.runLLMStep(ctx, stepID, def, prev, inputHash, state)
	default:
		return r.runEmailStep(ctx, stepID, def, prev, inputHash, state, result)
	}
}

// Pure steps journal one STEP_COMPLETED after execution. A crash
// before that commit re-executes the step on resume, which is safe
// only because pure steps have no side effects.
func (r *runner) runPureStep(ctx context.Context, stepID string, def stepDef, prev, inputHash string, state journal.StepState) (string, bool, error) {
	if state.State == journal.StateCompleted {
		output, err := payloadOutput(state.Completed.Payload)
		return output, false, err
	}
	output := pureOutput(def.name, r.opts.Topic, prev)
	payload, err := json.Marshal(map[string]string{"output": output})
	if err != nil {
		return "", false, err
	}
	if _, err := r.append(ctx, journal.Record{
		Kind:      journal.KindStepCompleted,
		StepID:    stepID,
		Name:      def.name,
		InputHash: inputHash,
		Payload:   payload,
	}); err != nil {
		return "", false, err
	}
	return output, true, nil
}

// LLM steps journal LLM_INTENT before the call and LLM_COMPLETED
// before the response reaches agent code, pinning the run to one
// path. On resume a completed call replays from the journal with no
// transport call and no tokens re-spent. An intent with no
// completion is re-sent under the same idempotency key; with the
// recorded transport that returns the same fixture response.
func (r *runner) runLLMStep(ctx context.Context, stepID string, def stepDef, prev, inputHash string, state journal.StepState) (output string, executed bool, err error) {
	replay := state.State == journal.StateOutcomeRecorded
	ctx, span := r.tracer.Start(ctx, "relay.llm", trace.WithAttributes(
		attribute.String("relay.name", def.name),
		attribute.Bool("relay.replay", replay),
		attribute.Bool("relay.reconciled", state.State == journal.StateIntentPending),
	))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	if replay {
		var payload struct {
			Content string `json:"content"`
			Model   string `json:"model"`
		}
		if err := json.Unmarshal(state.Outcome.Payload, &payload); err != nil {
			return "", false, err
		}
		span.SetAttributes(attribute.String("relay.llm_model", payload.Model))
		return payload.Content, false, nil
	}
	key := journal.DeriveIdempotencyKey(r.opts.RunID, stepID+"/llm/0", "llm:"+def.name, 0)
	if state.State != journal.StateIntentPending {
		request, err := json.Marshal(map[string]any{
			"provider": "recorded",
			"step":     def.name,
			"messages": []map[string]string{
				{"role": "user", "content": "Topic: " + r.opts.Topic + "\nPrevious step output: " + prev},
			},
		})
		if err != nil {
			return "", false, err
		}
		payload, err := json.Marshal(map[string]any{
			"provider":     "recorded",
			"request":      json.RawMessage(request),
			"effect_epoch": 0,
		})
		if err != nil {
			return "", false, err
		}
		if _, err := r.append(ctx, journal.Record{
			Kind:           journal.KindLLMIntent,
			StepID:         stepID,
			Name:           def.name,
			InputHash:      inputHash,
			IdempotencyKey: key,
			Payload:        payload,
		}); err != nil {
			return "", false, err
		}
	}
	resp, err := r.llm.Call(def.name)
	if err != nil {
		return "", false, err
	}
	span.SetAttributes(
		attribute.String("relay.llm_model", resp.Model),
		attribute.Int("relay.llm_prompt_tokens", resp.PromptTokens),
		attribute.Int("relay.llm_completion_tokens", resp.CompletionTokens),
	)
	payload, err := json.Marshal(map[string]any{
		"content":             resp.Content,
		"model":               resp.Model,
		"provider_request_id": resp.ProviderRequestID,
		"usage": map[string]int{
			"prompt_tokens":     resp.PromptTokens,
			"completion_tokens": resp.CompletionTokens,
			"total_tokens":      resp.PromptTokens + resp.CompletionTokens,
		},
		"reconciled": state.State == journal.StateIntentPending,
	})
	if err != nil {
		return "", false, err
	}
	if _, err := r.append(ctx, journal.Record{
		Kind:           journal.KindLLMCompleted,
		StepID:         stepID,
		Name:           def.name,
		InputHash:      inputHash,
		IdempotencyKey: key,
		Payload:        payload,
	}); err != nil {
		return "", false, err
	}
	return resp.Content, true, nil
}

// The email step is journal-before-execute: TOOL_INTENT commits
// before the send, TOOL_OUTCOME after it. Resume behavior by journal
// state:
//
//   - outcome recorded: replay the receipt, never send again.
//   - intent pending: the send may or may not have happened.
//     Reconcile by idempotency key lookup first. Found means record
//     the outcome as reconciled without sending. Authoritative
//     not-found means execute with the same key.
//   - not started: no intent proves no send happened, because the
//     send never runs before the intent commit is acknowledged.
func (r *runner) runEmailStep(ctx context.Context, stepID string, def stepDef, prev, inputHash string, state journal.StepState, result *Result) (output string, executed bool, err error) {
	replay := state.State == journal.StateOutcomeRecorded
	ctx, span := r.tracer.Start(ctx, "relay.tool", trace.WithAttributes(
		attribute.String("relay.name", def.name),
		attribute.String("relay.tool_name", def.name),
		attribute.Bool("relay.replay", replay),
	))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	msg := EmailMessage{
		To:      r.opts.To,
		Subject: "Relay demo research report: " + r.opts.Topic,
		Body:    prev,
	}
	key := journal.DeriveIdempotencyKey(r.opts.RunID, stepID+"/tool/0", def.name, 0)

	if state.State == journal.StateOutcomeRecorded {
		receipt, err := payloadReceipt(state.Outcome.Payload)
		if err != nil {
			return "", false, err
		}
		result.Email = &receipt
		return emailOutput(receipt), false, nil
	}

	reconciled := false
	span.SetAttributes(attribute.Bool("relay.reconciled", state.State == journal.StateIntentPending))
	if state.State == journal.StateIntentPending {
		receipt, found, err := r.email.Lookup(key)
		if err != nil {
			return "", false, err
		}
		if found {
			result.Reconciled = true
			if err := r.appendEmailOutcome(ctx, stepID, def, inputHash, key, receipt, true); err != nil {
				return "", false, err
			}
			result.Email = &receipt
			return emailOutput(receipt), true, nil
		}
		// Authoritative not-found: the effect did not happen, so
		// executing now under the same key is the first effect.
		reconciled = true
		result.Reconciled = true
	} else {
		payload, err := json.Marshal(map[string]any{
			"tool_name":    def.name,
			"arguments":    msg,
			"effect_epoch": 0,
		})
		if err != nil {
			return "", false, err
		}
		if _, err := r.append(ctx, journal.Record{
			Kind:           journal.KindToolIntent,
			StepID:         stepID,
			Name:           def.name,
			InputHash:      inputHash,
			IdempotencyKey: key,
			Payload:        payload,
		}); err != nil {
			return "", false, err
		}
	}

	receipt, err := r.email.Send(key, msg)
	if err != nil {
		return "", false, err
	}
	if r.opts.CrashAfterEmailEffect && !reconciled {
		// The effect happened; the outcome record did not. This is
		// the crash window reconciliation exists for.
		return "", false, fmt.Errorf("%w after email effect, before TOOL_OUTCOME", ErrSimulatedCrash)
	}
	if err := r.appendEmailOutcome(ctx, stepID, def, inputHash, key, receipt, reconciled); err != nil {
		return "", false, err
	}
	result.Email = &receipt
	return emailOutput(receipt), true, nil
}

func (r *runner) appendEmailOutcome(ctx context.Context, stepID string, def stepDef, inputHash, key string, receipt EmailReceipt, reconciled bool) error {
	payload, err := json.Marshal(map[string]any{
		"status":     journal.OutcomeSucceeded,
		"result":     receipt,
		"reconciled": reconciled,
	})
	if err != nil {
		return err
	}
	_, err = r.append(ctx, journal.Record{
		Kind:           journal.KindToolOutcome,
		StepID:         stepID,
		Name:           def.name,
		InputHash:      inputHash,
		IdempotencyKey: key,
		Payload:        payload,
	})
	return err
}

func emailOutput(receipt EmailReceipt) string {
	return fmt.Sprintf("email sent to %s as %s", receipt.To, receipt.MessageID)
}

func payloadOutput(raw json.RawMessage) (string, error) {
	var payload struct {
		Output string `json:"output"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", err
	}
	return payload.Output, nil
}

func payloadReceipt(raw json.RawMessage) (EmailReceipt, error) {
	var payload struct {
		Result EmailReceipt `json:"result"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return EmailReceipt{}, err
	}
	return payload.Result, nil
}

// pureOutput is the deterministic body of the pure steps. The mock
// sources are labeled mock; nothing here reads a clock, a random
// source, or the network, so re-execution after a crash before the
// STEP_COMPLETED commit produces the identical output.
func pureOutput(name, topic, prev string) string {
	switch name {
	case "extract_questions":
		return "Questions on " + topic + ": how are steps journaled, how are side effects made exactly once, what happens on resume?"
	case "search_sources_1":
		return "Mock search 1 for " + topic + ": source A (durable execution), source B (idempotency keys)"
	case "search_sources_2":
		return "Mock search 2 for " + topic + ": source C (LLM record and replay)"
	case "rank_sources":
		return "Ranked mock sources for " + topic + ": A, B, C"
	case "fetch_source_a":
		return "Mock source A text: a step journal lets a crashed agent resume from its last committed step."
	case "fetch_source_b":
		return "Mock source B text: at-least-once execution plus idempotency keys gives exactly-once effects."
	case "fetch_source_c":
		return "Mock source C text: recorded LLM responses keep a resumed run on the original path."
	case "compose_email":
		return strings.TrimSpace(prev)
	default:
		return name + ": " + prev
	}
}
