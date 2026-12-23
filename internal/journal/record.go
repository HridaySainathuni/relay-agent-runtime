// Package journal is Relay's step journal store.
//
// It implements the record format, deduplication rules, and BoltDB
// buckets from DESIGN.md (mirrored from relay/DESIGN.md in
// go-job-queue): runs, journal, steps, and idempotency. Appends are
// deduplicating and always return the record that was actually
// stored, so a caller retrying after a lost acknowledgement never
// acts on an unstored record. The store itself is one BoltDB file;
// internal/raftjournal replicates it through Raft by applying the
// same operations, with explicit apply times, on every replica.
package journal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// SchemaVersion is the current journal record format version.
const SchemaVersion = 1

// MaxPayloadBytes caps a single record payload, per DESIGN.md.
const MaxPayloadBytes = 256 * 1024

// Kind is a journal record kind.
type Kind string

const (
	KindRunStarted    Kind = "RUN_STARTED"
	KindStepCompleted Kind = "STEP_COMPLETED"
	KindStepFailed    Kind = "STEP_FAILED"
	KindToolIntent    Kind = "TOOL_INTENT"
	KindToolOutcome   Kind = "TOOL_OUTCOME"
	KindLLMIntent     Kind = "LLM_INTENT"
	KindLLMCompleted  Kind = "LLM_COMPLETED"
	KindRunCompleted  Kind = "RUN_COMPLETED"
	KindRunFailed     Kind = "RUN_FAILED"
	KindRunHalted     Kind = "RUN_HALTED"
)

func (k Kind) valid() bool {
	switch k {
	case KindRunStarted, KindStepCompleted, KindStepFailed,
		KindToolIntent, KindToolOutcome, KindLLMIntent,
		KindLLMCompleted, KindRunCompleted, KindRunFailed,
		KindRunHalted:
		return true
	}
	return false
}

func (k Kind) isIntent() bool {
	return k == KindToolIntent || k == KindLLMIntent
}

func (k Kind) isOutcome() bool {
	return k == KindToolOutcome || k == KindLLMCompleted
}

func (k Kind) isTerminal() bool {
	return k == KindRunCompleted || k == KindRunFailed || k == KindRunHalted
}

func (k Kind) isStepRecord() bool {
	return k == KindStepCompleted || k == KindStepFailed || k.isIntent() || k.isOutcome()
}

// Record is one journal entry. Seq is assigned by the store, per run,
// starting at 0 with no gaps. CreatedAt is informational only; nothing
// orders by it. Payload is canonical JSON (sorted keys, no
// insignificant whitespace) and is canonicalized by the store on
// append.
type Record struct {
	SchemaVersion  int             `json:"schema_version"`
	RunID          string          `json:"run_id"`
	Seq            int64           `json:"seq"`
	StepID         string          `json:"step_id,omitempty"`
	ParentStepID   string          `json:"parent_step_id,omitempty"`
	Kind           Kind            `json:"kind"`
	Attempt        int             `json:"attempt,omitempty"`
	Name           string          `json:"name,omitempty"`
	InputHash      string          `json:"input_hash,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	FencingToken   int64           `json:"fencing_token,omitempty"`
	TraceID        string          `json:"trace_id,omitempty"`
	SpanID         string          `json:"span_id,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	Payload        json.RawMessage `json:"payload,omitempty"`
}

// AppendResult is what an append returns: the stored record and
// whether this call was a deduplicated retry of an earlier append.
type AppendResult struct {
	Record       Record
	Deduplicated bool
}

// RunStatus is the lifecycle state of a run.
type RunStatus string

const (
	RunStatusRunning   RunStatus = "running"
	RunStatusCompleted RunStatus = "completed"
	RunStatusFailed    RunStatus = "failed"
	RunStatusHalted    RunStatus = "halted"
)

// RunState is the runs-bucket view of one run.
type RunState struct {
	RunID               string
	Status              RunStatus
	StartIdempotencyKey string
	AgentName           string
	// JournalLength is the number of records in the run journal,
	// which is also the seq the next append will be assigned.
	JournalLength  int64
	LeaseOwner     string
	FencingToken   int64
	LeaseExpiresAt time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// ReconciliationState describes where a step stands with respect to
// the journal-before-execute protocol.
type ReconciliationState string

const (
	// StateNotStarted: no record for the step. For a tool step this
	// proves the effect did not happen, because the SDK never
	// executes before the intent commit is acknowledged.
	StateNotStarted ReconciliationState = "not_started"
	// StateIntentPending: an intent is journaled with no outcome.
	// The effect may or may not have happened; resume must
	// reconcile by idempotency key before re-executing.
	StateIntentPending ReconciliationState = "intent_pending_reconciliation"
	// StateOutcomeRecorded: an outcome is journaled. Replay returns
	// it and never re-executes. OutcomeStatus distinguishes a
	// success from a definitive failure with no effect.
	StateOutcomeRecorded ReconciliationState = "outcome_recorded"
	// StateCompleted: a pure step completed and its output is
	// journaled.
	StateCompleted ReconciliationState = "completed"
	// StateFailed: the last record for the step is a failure with no
	// completion or outcome after it.
	StateFailed ReconciliationState = "failed"
)

// Tool outcome statuses, from DESIGN.md. A timeout is never recorded
// as either of these; it is an unknown outcome and stays in
// StateIntentPending until reconciliation resolves it.
const (
	OutcomeSucceeded      = "succeeded"
	OutcomeFailedNoEffect = "failed_no_effect"
)

// StepState is the steps-bucket view of one step, with pointers into
// the journal resolved to the records themselves.
type StepState struct {
	RunID         string
	StepID        string
	Name          string
	InputHash     string
	State         ReconciliationState
	Attempts      int
	EffectEpoch   int
	OutcomeStatus string
	Intent        *Record
	Outcome       *Record
	Completed     *Record
	LastFailure   *Record
}

var (
	ErrRunNotFound         = errors.New("journal: run not found")
	ErrRunExists           = errors.New("journal: run already exists with a different start idempotency key")
	ErrRunTerminal         = errors.New("journal: run is in a terminal state")
	ErrDivergence          = errors.New("journal: record diverges from the journaled step")
	ErrStaleFencingToken   = errors.New("journal: stale fencing token")
	ErrPayloadTooLarge     = errors.New("journal: payload exceeds size cap")
	ErrNoIntent            = errors.New("journal: outcome has no journaled intent")
	ErrOutcomeConflict     = errors.New("journal: conflicting outcome for step, first writer wins")
	ErrIdempotencyConflict = errors.New("journal: idempotency key already used by a different record")
	ErrLeaseHeld           = errors.New("journal: run lease held by another owner")
	ErrInvalidRecord       = errors.New("journal: invalid record")
	// ErrNotLeader is returned by the Raft-replicated store when a
	// write or replay read reaches a follower. Writes and reads for
	// replay go to the leader only (DESIGN.md); the concrete error
	// is *NotLeaderError and carries the leader hint.
	ErrNotLeader = errors.New("journal: not the leader")
)

// NotLeaderError is ErrNotLeader with the current leader hint, when
// one is known. LeaderID and LeaderAddress are empty during an
// election.
type NotLeaderError struct {
	LeaderID      string
	LeaderAddress string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return ErrNotLeader.Error() + " (no leader known)"
	}
	return fmt.Sprintf("%s (leader is %s at %s)", ErrNotLeader, e.LeaderID, e.LeaderAddress)
}

func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// DeriveIdempotencyKey derives the idempotency key for one logical
// tool or LLM call, exactly as specified in DESIGN.md. The key
// depends on the identity of the call, never on its arguments and
// never on the attempt, so every retry of the same logical call
// carries the same key. effectEpoch starts at 0 and increments only
// after a journaled outcome that proves no effect happened.
func DeriveIdempotencyKey(runID, toolCallID, toolName string, effectEpoch int) string {
	sum := sha256.Sum256([]byte(runID + "\x00" + toolCallID + "\x00" + toolName + "\x00" + strconv.Itoa(effectEpoch)))
	return "relay:v1:" + hex.EncodeToString(sum[:])
}

// CanonicalJSON returns the canonical encoding of a JSON value:
// sorted object keys and no insignificant whitespace. Number literals
// are preserved as written.
func CanonicalJSON(raw json.RawMessage) (json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("%w: payload is not valid JSON: %v", ErrInvalidRecord, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: payload has trailing data", ErrInvalidRecord)
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	return out, nil
}

// HashInput returns the SHA-256 of the canonical encoding of a JSON
// input, hex encoded. This is the input_hash stored on step and tool
// records for divergence checks.
func HashInput(raw json.RawMessage) (string, error) {
	canonical, err := CanonicalJSON(raw)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// HashValue marshals v to JSON and returns its input hash.
func HashValue(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return HashInput(raw)
}
