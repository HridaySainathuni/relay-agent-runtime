package journal

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.etcd.io/bbolt"
)

var (
	bucketRuns        = []byte("runs")
	bucketJournal     = []byte("journal")
	bucketSteps       = []byte("steps")
	bucketIdempotency = []byte("idempotency")
	bucketMeta        = []byte("meta")
)

// keyAppliedIndex in the meta bucket holds the highest Raft log
// index applied to this store. See ApplyOperationOnce.
var keyAppliedIndex = []byte("applied_index")

// Store is a BoltDB-backed journal store. One append is one BoltDB
// transaction. A Store is safe for concurrent use; BoltDB serializes
// writers, which is what makes per-run seq gapless and duplicate
// appends deduplicate instead of racing.
type Store struct {
	// mu guards db against Restore swapping the underlying file.
	// Ordinary operations hold a read lock; BoltDB itself serializes
	// writers.
	mu   sync.RWMutex
	db   *bbolt.DB
	path string
	now  func() time.Time
}

// Open opens or creates the journal store at path.
func Open(path string) (*Store, error) {
	return open(path, time.Now)
}

func open(path string, now func() time.Time) (*Store, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("journal: open %s: %w", path, err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{bucketRuns, bucketJournal, bucketSteps, bucketIdempotency, bucketMeta} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("journal: init buckets: %w", err)
	}
	return &Store{db: db, path: path, now: now}, nil
}

// Close closes the underlying BoltDB file. Reopening the same path
// recovers the full journal, run state, and idempotency index.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Close()
}

// Snapshot writes a consistent copy of the whole journal database to
// w. It is the Raft FSM snapshot: a lagging replica restores from
// these bytes instead of replaying the full log.
func (s *Store) Snapshot(w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.View(func(tx *bbolt.Tx) error {
		_, err := tx.WriteTo(w)
		return err
	})
}

// Restore replaces the journal contents with a snapshot produced by
// Snapshot. The snapshot is written to a sibling temp file and
// renamed over the database, so a failed restore leaves the old
// journal in place.
func (s *Store) Restore(r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("journal: read snapshot: %w", err)
	}
	if len(data) == 0 {
		return fmt.Errorf("%w: empty snapshot", ErrInvalidRecord)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".journal-restore-*")
	if err != nil {
		return fmt.Errorf("journal: restore temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("journal: write snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("journal: write snapshot: %w", err)
	}
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("journal: close for restore: %w", err)
	}
	backup := s.path + ".restore-backup"
	_ = os.Remove(backup)
	if err := os.Rename(s.path, backup); err != nil {
		// Best effort: reopen the untouched database.
		if db, oerr := bbolt.Open(s.path, 0o600, &bbolt.Options{Timeout: 5 * time.Second}); oerr == nil {
			s.db = db
		}
		return fmt.Errorf("journal: restore backup: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Rename(backup, s.path)
		if db, oerr := bbolt.Open(s.path, 0o600, &bbolt.Options{Timeout: 5 * time.Second}); oerr == nil {
			s.db = db
		}
		return fmt.Errorf("journal: restore rename: %w", err)
	}
	db, err := bbolt.Open(s.path, 0o600, &bbolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		_ = os.Remove(s.path)
		_ = os.Rename(backup, s.path)
		if old, oerr := bbolt.Open(s.path, 0o600, &bbolt.Options{Timeout: 5 * time.Second}); oerr == nil {
			s.db = old
		}
		return fmt.Errorf("journal: open restored snapshot: %w", err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{bucketRuns, bucketJournal, bucketSteps, bucketIdempotency, bucketMeta} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return fmt.Errorf("journal: init restored buckets: %w", err)
	}
	s.db = db
	_ = os.Remove(backup)
	return nil
}

// runRecord is the stored form of RunState.
type runRecord struct {
	RunID               string    `json:"run_id"`
	Status              RunStatus `json:"status"`
	StartIdempotencyKey string    `json:"start_idempotency_key"`
	AgentName           string    `json:"agent_name,omitempty"`
	NextSeq             int64     `json:"next_seq"`
	LeaseOwner          string    `json:"lease_owner,omitempty"`
	FencingToken        int64     `json:"fencing_token,omitempty"`
	LeaseExpiresAt      time.Time `json:"lease_expires_at,omitempty"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

func (r *runRecord) state() RunState {
	return RunState{
		RunID:               r.RunID,
		Status:              r.Status,
		StartIdempotencyKey: r.StartIdempotencyKey,
		AgentName:           r.AgentName,
		JournalLength:       r.NextSeq,
		LeaseOwner:          r.LeaseOwner,
		FencingToken:        r.FencingToken,
		LeaseExpiresAt:      r.LeaseExpiresAt,
		CreatedAt:           r.CreatedAt,
		UpdatedAt:           r.UpdatedAt,
	}
}

// stepIndex is the stored form of the steps bucket: pointers (seqs)
// into the journal for the latest intent, outcome, completion, and
// failures of one step. A seq of -1 means absent.
type stepIndex struct {
	Name         string         `json:"name,omitempty"`
	InputHash    string         `json:"input_hash,omitempty"`
	IntentSeq    int64          `json:"intent_seq"`
	OutcomeSeq   int64          `json:"outcome_seq"`
	CompletedSeq int64          `json:"completed_seq"`
	Failures     []failureIndex `json:"failures,omitempty"`
	Attempts     int            `json:"attempts,omitempty"`
}

type failureIndex struct {
	Attempt int   `json:"attempt"`
	Seq     int64 `json:"seq"`
}

func newStepIndex() *stepIndex {
	return &stepIndex{IntentSeq: -1, OutcomeSeq: -1, CompletedSeq: -1}
}

// idempotencyPointer is the stored form of the idempotency bucket:
// the journal record that first used a key.
type idempotencyPointer struct {
	RunID string `json:"run_id"`
	Seq   int64  `json:"seq"`
}

func journalKey(runID string, seq int64) []byte {
	key := make([]byte, 0, len(runID)+1+8)
	key = append(key, runID...)
	key = append(key, 0)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(seq))
	return append(key, buf[:]...)
}

func stepKey(runID, stepID string) []byte {
	key := make([]byte, 0, len(runID)+1+len(stepID))
	key = append(key, runID...)
	key = append(key, 0)
	return append(key, stepID...)
}

func getRun(tx *bbolt.Tx, runID string) (*runRecord, error) {
	raw := tx.Bucket(bucketRuns).Get([]byte(runID))
	if raw == nil {
		return nil, ErrRunNotFound
	}
	var run runRecord
	if err := json.Unmarshal(raw, &run); err != nil {
		return nil, fmt.Errorf("journal: decode run %s: %w", runID, err)
	}
	return &run, nil
}

func putRun(tx *bbolt.Tx, run *runRecord) error {
	raw, err := json.Marshal(run)
	if err != nil {
		return err
	}
	return tx.Bucket(bucketRuns).Put([]byte(run.RunID), raw)
}

func getRecord(tx *bbolt.Tx, runID string, seq int64) (Record, error) {
	raw := tx.Bucket(bucketJournal).Get(journalKey(runID, seq))
	if raw == nil {
		return Record{}, fmt.Errorf("journal: record %s seq %d missing", runID, seq)
	}
	var rec Record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return Record{}, fmt.Errorf("journal: decode record %s seq %d: %w", runID, seq, err)
	}
	return rec, nil
}

func getStepIndex(tx *bbolt.Tx, runID, stepID string) (*stepIndex, error) {
	raw := tx.Bucket(bucketSteps).Get(stepKey(runID, stepID))
	if raw == nil {
		return nil, nil
	}
	idx := newStepIndex()
	if err := json.Unmarshal(raw, idx); err != nil {
		return nil, fmt.Errorf("journal: decode step %s/%s: %w", runID, stepID, err)
	}
	return idx, nil
}

func putStepIndex(tx *bbolt.Tx, runID, stepID string, idx *stepIndex) error {
	raw, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	return tx.Bucket(bucketSteps).Put(stepKey(runID, stepID), raw)
}

func getIdempotencyPointer(tx *bbolt.Tx, key string) (*idempotencyPointer, error) {
	raw := tx.Bucket(bucketIdempotency).Get([]byte(key))
	if raw == nil {
		return nil, nil
	}
	var ptr idempotencyPointer
	if err := json.Unmarshal(raw, &ptr); err != nil {
		return nil, fmt.Errorf("journal: decode idempotency key: %w", err)
	}
	return &ptr, nil
}

// OperationKind names one replicated journal mutation. The Raft log
// command carries an Operation; the FSM applies it through
// ApplyOperationOnce.
type OperationKind string

const (
	OpStartRun     OperationKind = "start_run"
	OpAppend       OperationKind = "append"
	OpAcquireLease OperationKind = "acquire_lease"
	OpRenewLease   OperationKind = "renew_lease"
	OpReleaseLease OperationKind = "release_lease"
)

// LeaseOperation is the payload of a lease Operation.
type LeaseOperation struct {
	RunID    string        `json:"run_id"`
	Owner    string        `json:"owner"`
	Token    int64         `json:"token,omitempty"`
	Duration time.Duration `json:"duration,omitempty"`
}

// Operation is one journal mutation, as replicated through Raft.
type Operation struct {
	Kind     OperationKind    `json:"kind"`
	StartRun *StartRunRequest `json:"start_run,omitempty"`
	Record   *Record          `json:"record,omitempty"`
	Lease    *LeaseOperation  `json:"lease,omitempty"`
}

// OperationResult is what applying an Operation produced. Append is
// set for OpStartRun and OpAppend; Token and ExpiresAt for lease
// grants and renewals.
type OperationResult struct {
	Append    AppendResult
	Token     int64
	ExpiresAt time.Time
}

// ApplyOperationOnce applies op at Raft log index, exactly once.
// hashicorp/raft replays the log to the FSM when a node restarts
// without a snapshot, so an operation that is not naturally
// idempotent (a lease grant increments the fencing token) would
// corrupt state on replay. The applied index is recorded in the
// meta bucket in the same BoltDB transaction as the operation
// itself, so a crash cannot commit one without the other, and a
// replayed index is skipped. Deterministic operation errors
// (divergence, lease held, stale fencing token) also mark the
// index applied: the decision was made, and re-deciding it against
// later state could flip it. Storage errors roll back and leave
// the index unapplied for retry.
//
// Calls with a nonzero index must be sequential, which the Raft
// FSM guarantees. Index 0 means untracked (single-node use) and
// always applies. The returned applied flag is false when the
// index was already applied and op was skipped.
func (s *Store) ApplyOperationOnce(index uint64, op Operation, at time.Time) (OperationResult, bool, error) {
	switch op.Kind {
	case OpStartRun:
		if op.StartRun == nil {
			return s.markApplied(index, fmt.Errorf("%w: start_run operation without request", ErrInvalidRecord))
		}
		res, applied, err := s.startRunAt(index, *op.StartRun, at)
		return OperationResult{Append: res}, applied, err
	case OpAppend:
		if op.Record == nil {
			return s.markApplied(index, fmt.Errorf("%w: append operation without record", ErrInvalidRecord))
		}
		res, applied, err := s.appendAt(index, *op.Record, at)
		return OperationResult{Append: res}, applied, err
	case OpAcquireLease, OpRenewLease, OpReleaseLease:
		if op.Lease == nil {
			return s.markApplied(index, fmt.Errorf("%w: %s operation without lease", ErrInvalidRecord, op.Kind))
		}
		switch op.Kind {
		case OpAcquireLease:
			token, expires, applied, err := s.acquireLeaseAt(index, op.Lease.RunID, op.Lease.Owner, op.Lease.Duration, at)
			return OperationResult{Token: token, ExpiresAt: expires}, applied, err
		case OpRenewLease:
			expires, applied, err := s.renewLeaseAt(index, op.Lease.RunID, op.Lease.Owner, op.Lease.Token, op.Lease.Duration, at)
			return OperationResult{ExpiresAt: expires}, applied, err
		default:
			applied, err := s.releaseLeaseAt(index, op.Lease.RunID, op.Lease.Owner, op.Lease.Token, at)
			return OperationResult{}, applied, err
		}
	default:
		return s.markApplied(index, fmt.Errorf("%w: unknown operation %q", ErrInvalidRecord, op.Kind))
	}
}

// markApplied records index as applied without changing journal
// state, for operations that failed validation before reaching the
// store. It returns the validation error unless the index was
// already applied, in which case the replay is skipped silently.
func (s *Store) markApplied(index uint64, opErr error) (OperationResult, bool, error) {
	applied, err := s.applyOnce(index, func(tx *bbolt.Tx) error { return nil })
	if err != nil {
		return OperationResult{}, false, err
	}
	if !applied {
		return OperationResult{}, false, nil
	}
	return OperationResult{}, true, opErr
}

// alreadyApplied reports whether index has been applied. Index 0 is
// untracked and never already applied.
func (s *Store) alreadyApplied(index uint64) bool {
	if index == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	applied := false
	_ = s.db.View(func(tx *bbolt.Tx) error {
		applied = appliedIndex(tx) >= index
		return nil
	})
	return applied
}

func appliedIndex(tx *bbolt.Tx) uint64 {
	bucket := tx.Bucket(bucketMeta)
	if bucket == nil {
		return 0
	}
	raw := bucket.Get(keyAppliedIndex)
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

// isDeterministicOpError reports whether err is a journal decision
// (divergence, lease held, and friends) rather than a storage
// failure. Decisions mark the log index applied; storage failures
// roll back for retry.
func isDeterministicOpError(err error) bool {
	for _, sentinel := range []error{
		ErrRunNotFound, ErrRunExists, ErrRunTerminal, ErrDivergence,
		ErrStaleFencingToken, ErrPayloadTooLarge, ErrNoIntent,
		ErrOutcomeConflict, ErrIdempotencyConflict, ErrLeaseHeld,
		ErrInvalidRecord,
	} {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

// applyOnce runs fn in one BoltDB transaction and records index as
// applied in the same transaction. fn must not write before
// returning a deterministic operation error; every journal
// operation validates first and writes last, which is what makes
// committing the index alongside a decision error safe.
func (s *Store) applyOnce(index uint64, fn func(tx *bbolt.Tx) error) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	applied := true
	var opErr error
	err := s.db.Update(func(tx *bbolt.Tx) error {
		if index > 0 && appliedIndex(tx) >= index {
			applied = false
			return nil
		}
		opErr = fn(tx)
		if opErr != nil && !isDeterministicOpError(opErr) {
			return opErr
		}
		if index > 0 {
			bucket, err := tx.CreateBucketIfNotExists(bucketMeta)
			if err != nil {
				return err
			}
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], index)
			if err := bucket.Put(keyAppliedIndex, raw[:]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return applied, opErr
}

// StartRunRequest creates a run. RunID is client generated and
// StartIdempotencyKey makes creation safe to retry: starting again
// with the same start key returns the existing run's RUN_STARTED
// record with Deduplicated set, even if the retry carries a
// different run ID, because the start key is the identity of the
// start operation.
type StartRunRequest struct {
	RunID               string          `json:"run_id"`
	StartIdempotencyKey string          `json:"start_idempotency_key"`
	AgentName           string          `json:"agent_name,omitempty"`
	CodeVersion         string          `json:"code_version,omitempty"`
	Input               json.RawMessage `json:"input,omitempty"`
	TraceID             string          `json:"trace_id,omitempty"`
	// SpanID is the run's OpenTelemetry root span ID, persisted on
	// RUN_STARTED beside TraceID so a resume parents its spans to
	// the same root identity. Empty for runs started before tracing.
	SpanID string `json:"span_id,omitempty"`
}

// StartRun appends RUN_STARTED for a new run, or returns the stored
// record for a repeated start idempotency key.
func (s *Store) StartRun(req StartRunRequest) (AppendResult, error) {
	return s.StartRunAt(req, s.now())
}

// StartRunAt is StartRun with an explicit apply time. The Raft FSM
// passes the timestamp carried in the log command, so every replica
// stamps the record identically instead of using its own wall clock.
func (s *Store) StartRunAt(req StartRunRequest, at time.Time) (AppendResult, error) {
	res, _, err := s.startRunAt(0, req, at)
	return res, err
}

func (s *Store) startRunAt(index uint64, req StartRunRequest, at time.Time) (AppendResult, bool, error) {
	if s.alreadyApplied(index) {
		return AppendResult{}, false, nil
	}
	prepErr := func(err error) (AppendResult, bool, error) {
		_, applied, markErr := s.markApplied(index, err)
		if markErr != nil {
			return AppendResult{}, false, markErr
		}
		if !applied {
			return AppendResult{}, false, nil
		}
		return AppendResult{}, true, err
	}
	if req.RunID == "" || req.StartIdempotencyKey == "" {
		return prepErr(fmt.Errorf("%w: run_id and start idempotency key are required", ErrInvalidRecord))
	}
	if len(req.Input) > MaxPayloadBytes {
		return prepErr(ErrPayloadTooLarge)
	}
	var inputHash string
	if len(req.Input) > 0 {
		h, err := HashInput(req.Input)
		if err != nil {
			return prepErr(err)
		}
		inputHash = h
	}
	payload, err := json.Marshal(map[string]any{
		"agent_name":            req.AgentName,
		"code_version":          req.CodeVersion,
		"start_idempotency_key": req.StartIdempotencyKey,
		"input":                 json.RawMessage(orNull(req.Input)),
	})
	if err != nil {
		return prepErr(err)
	}

	var result AppendResult
	applied, err := s.applyOnce(index, func(tx *bbolt.Tx) error {
		if ptr, err := getIdempotencyPointer(tx, req.StartIdempotencyKey); err != nil {
			return err
		} else if ptr != nil {
			rec, err := getRecord(tx, ptr.RunID, ptr.Seq)
			if err != nil {
				return err
			}
			if rec.Kind != KindRunStarted {
				return fmt.Errorf("%w: start key already used by a %s record", ErrIdempotencyConflict, rec.Kind)
			}
			result = AppendResult{Record: rec, Deduplicated: true}
			return nil
		}
		if _, err := getRun(tx, req.RunID); err == nil {
			return ErrRunExists
		} else if err != ErrRunNotFound {
			return err
		}

		now := at.UTC()
		run := &runRecord{
			RunID:               req.RunID,
			Status:              RunStatusRunning,
			StartIdempotencyKey: req.StartIdempotencyKey,
			AgentName:           req.AgentName,
			NextSeq:             1,
			CreatedAt:           now,
			UpdatedAt:           now,
		}
		rec := Record{
			SchemaVersion:  SchemaVersion,
			RunID:          req.RunID,
			Seq:            0,
			Kind:           KindRunStarted,
			Name:           req.AgentName,
			InputHash:      inputHash,
			IdempotencyKey: req.StartIdempotencyKey,
			TraceID:        req.TraceID,
			SpanID:         req.SpanID,
			CreatedAt:      now,
			Payload:        payload,
		}
		if err := s.putRecord(tx, rec); err != nil {
			return err
		}
		if err := putRun(tx, run); err != nil {
			return err
		}
		result = AppendResult{Record: rec}
		return nil
	})
	return result, applied, err
}

func orNull(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("null")
	}
	return raw
}

// putRecord writes a record to the journal bucket and indexes its
// idempotency key if it has one.
func (s *Store) putRecord(tx *bbolt.Tx, rec Record) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketJournal).Put(journalKey(rec.RunID, rec.Seq), raw); err != nil {
		return err
	}
	// Index the first record that used a key. An outcome carries the
	// same key as its intent and must not move the pointer.
	if rec.IdempotencyKey != "" && tx.Bucket(bucketIdempotency).Get([]byte(rec.IdempotencyKey)) == nil {
		ptr, err := json.Marshal(idempotencyPointer{RunID: rec.RunID, Seq: rec.Seq})
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketIdempotency).Put([]byte(rec.IdempotencyKey), ptr); err != nil {
			return err
		}
	}
	return nil
}

// Append appends one record to a run's journal and returns the
// stored record. Retries are safe: an append that repeats an
// already-stored logical record (same step, kind, idempotency key,
// and input hash) returns the stored record with Deduplicated set
// and writes nothing. A record that contradicts the journal (same
// step, different input hash; a second, different outcome) is
// rejected and writes nothing. RUN_STARTED goes through StartRun.
func (s *Store) Append(rec Record) (AppendResult, error) {
	return s.AppendAt(rec, s.now())
}

// AppendAt is Append with an explicit apply time, for the Raft FSM:
// the log command carries the proposer's timestamp so replicas agree
// on CreatedAt and run UpdatedAt bit for bit.
func (s *Store) AppendAt(rec Record, at time.Time) (AppendResult, error) {
	res, _, err := s.appendAt(0, rec, at)
	return res, err
}

func (s *Store) appendAt(index uint64, rec Record, at time.Time) (AppendResult, bool, error) {
	if s.alreadyApplied(index) {
		return AppendResult{}, false, nil
	}
	prepErr := func(err error) (AppendResult, bool, error) {
		_, applied, markErr := s.markApplied(index, err)
		if markErr != nil {
			return AppendResult{}, false, markErr
		}
		if !applied {
			return AppendResult{}, false, nil
		}
		return AppendResult{}, true, err
	}
	if err := validateAppend(&rec); err != nil {
		return prepErr(err)
	}
	if len(rec.Payload) > 0 {
		canonical, err := CanonicalJSON(rec.Payload)
		if err != nil {
			return prepErr(err)
		}
		rec.Payload = canonical
	}

	var result AppendResult
	applied, err := s.applyOnce(index, func(tx *bbolt.Tx) error {
		run, err := getRun(tx, rec.RunID)
		if err != nil {
			return err
		}
		if err := checkFencing(run, rec.FencingToken); err != nil {
			return err
		}

		var idx *stepIndex
		if rec.Kind.isStepRecord() {
			idx, err = getStepIndex(tx, rec.RunID, rec.StepID)
			if err != nil {
				return err
			}
			if idx == nil {
				idx = newStepIndex()
			}
			if err := checkStepIdentity(idx, rec); err != nil {
				return err
			}
		}

		// Deduplication and conflict checks. A deduplicated retry
		// returns the stored record even if the run has since
		// reached a terminal state; it writes nothing either way.
		if stored, dedup, err := s.checkDuplicate(tx, run, idx, rec); err != nil {
			return err
		} else if dedup {
			result = AppendResult{Record: stored, Deduplicated: true}
			return nil
		}

		if run.Status != RunStatusRunning {
			return fmt.Errorf("%w: %s", ErrRunTerminal, run.Status)
		}
		if rec.IdempotencyKey != "" {
			ptr, err := getIdempotencyPointer(tx, rec.IdempotencyKey)
			if err != nil {
				return err
			}
			if ptr != nil {
				// An outcome legitimately reuses its intent's key;
				// checkDuplicate already verified the match. Any
				// other reuse is a conflict.
				existing, err := getRecord(tx, ptr.RunID, ptr.Seq)
				if err != nil {
					return err
				}
				sameStepOutcome := rec.Kind.isOutcome() && existing.Kind.isIntent() &&
					existing.RunID == rec.RunID && existing.StepID == rec.StepID
				if !sameStepOutcome {
					return fmt.Errorf("%w: key first used by run %s seq %d", ErrIdempotencyConflict, ptr.RunID, ptr.Seq)
				}
			}
		}

		now := at.UTC()
		rec.Seq = run.NextSeq
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = now
		}
		if err := s.putRecord(tx, rec); err != nil {
			return err
		}
		run.NextSeq++
		run.UpdatedAt = now
		switch rec.Kind {
		case KindRunCompleted:
			run.Status = RunStatusCompleted
		case KindRunFailed:
			run.Status = RunStatusFailed
		case KindRunHalted:
			run.Status = RunStatusHalted
		}
		if err := putRun(tx, run); err != nil {
			return err
		}
		if idx != nil {
			applyToStepIndex(idx, rec)
			if err := putStepIndex(tx, rec.RunID, rec.StepID, idx); err != nil {
				return err
			}
		}
		result = AppendResult{Record: rec}
		return nil
	})
	return result, applied, err
}

func validateAppend(rec *Record) error {
	if rec.RunID == "" {
		return fmt.Errorf("%w: run_id is required", ErrInvalidRecord)
	}
	if !rec.Kind.valid() {
		return fmt.Errorf("%w: unknown kind %q", ErrInvalidRecord, rec.Kind)
	}
	if rec.Kind == KindRunStarted {
		return fmt.Errorf("%w: RUN_STARTED goes through StartRun", ErrInvalidRecord)
	}
	if rec.SchemaVersion == 0 {
		rec.SchemaVersion = SchemaVersion
	}
	if rec.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %d", ErrInvalidRecord, rec.SchemaVersion)
	}
	if len(rec.Payload) > MaxPayloadBytes {
		return ErrPayloadTooLarge
	}
	if rec.Kind.isStepRecord() {
		if rec.StepID == "" {
			return fmt.Errorf("%w: step_id is required for %s", ErrInvalidRecord, rec.Kind)
		}
		if rec.Attempt == 0 {
			rec.Attempt = 1
		}
		if rec.Attempt < 0 {
			return fmt.Errorf("%w: attempt must be positive", ErrInvalidRecord)
		}
	}
	if rec.Kind.isIntent() {
		if rec.IdempotencyKey == "" {
			return fmt.Errorf("%w: idempotency_key is required for %s", ErrInvalidRecord, rec.Kind)
		}
		if rec.InputHash == "" {
			return fmt.Errorf("%w: input_hash is required for %s", ErrInvalidRecord, rec.Kind)
		}
	}
	if rec.Kind.isOutcome() && rec.IdempotencyKey == "" {
		return fmt.Errorf("%w: idempotency_key is required for %s", ErrInvalidRecord, rec.Kind)
	}
	return nil
}

// checkFencing enforces run ownership. Before any lease is granted
// the token is 0 and appends carry 0. Once a lease exists, only the
// current token may append; after a release, no append is accepted
// until a new lease is granted with a higher token, so a zombie
// owner cannot write in the gap.
func checkFencing(run *runRecord, token int64) error {
	if run.LeaseOwner == "" && run.FencingToken == 0 && token == 0 {
		return nil
	}
	if run.LeaseOwner != "" && token == run.FencingToken {
		return nil
	}
	return fmt.Errorf("%w: append carries token %d, run is at token %d (owner %q)",
		ErrStaleFencingToken, token, run.FencingToken, run.LeaseOwner)
}

// checkStepIdentity rejects a record whose name or input hash
// contradicts what the journal already holds for the step. That is
// the divergence case: code or inputs changed under a live run.
func checkStepIdentity(idx *stepIndex, rec Record) error {
	if idx.Name != "" && rec.Name != "" && idx.Name != rec.Name {
		return fmt.Errorf("%w: step %s journaled as %q, append says %q",
			ErrDivergence, rec.StepID, idx.Name, rec.Name)
	}
	if idx.InputHash != "" && rec.InputHash != "" && idx.InputHash != rec.InputHash {
		return fmt.Errorf("%w: step %s input hash changed", ErrDivergence, rec.StepID)
	}
	return nil
}

// checkDuplicate reports whether rec repeats an already-stored
// logical record, returning the stored record if so. It also
// rejects outcomes that conflict with the stored one and outcomes
// with no intent to attach to.
func (s *Store) checkDuplicate(tx *bbolt.Tx, run *runRecord, idx *stepIndex, rec Record) (Record, bool, error) {
	switch {
	case rec.Kind.isIntent():
		if idx.IntentSeq < 0 {
			return Record{}, false, nil
		}
		intent, err := getRecord(tx, rec.RunID, idx.IntentSeq)
		if err != nil {
			return Record{}, false, err
		}
		if intent.IdempotencyKey == rec.IdempotencyKey {
			// Input hash equality is already enforced by
			// checkStepIdentity.
			return intent, true, nil
		}
		// A different key for the same step is a new logical
		// attempt only after a journaled outcome proving no
		// effect happened, which increments the effect epoch
		// and derives a fresh key. Anything else is divergence:
		// the step already has an intent, and possibly an
		// effect, under another key.
		if idx.OutcomeSeq >= 0 {
			outcome, err := getRecord(tx, rec.RunID, idx.OutcomeSeq)
			if err != nil {
				return Record{}, false, err
			}
			if outcomeStatus(outcome) == OutcomeFailedNoEffect {
				return Record{}, false, nil
			}
		}
		return Record{}, false, fmt.Errorf("%w: step %s already has an intent under a different idempotency key",
			ErrDivergence, rec.StepID)

	case rec.Kind.isOutcome():
		if idx.IntentSeq < 0 {
			return Record{}, false, fmt.Errorf("%w: step %s", ErrNoIntent, rec.StepID)
		}
		intent, err := getRecord(tx, rec.RunID, idx.IntentSeq)
		if err != nil {
			return Record{}, false, err
		}
		if intent.IdempotencyKey != rec.IdempotencyKey {
			return Record{}, false, fmt.Errorf("%w: outcome key does not match intent key for step %s",
				ErrDivergence, rec.StepID)
		}
		if idx.OutcomeSeq < 0 {
			return Record{}, false, nil
		}
		outcome, err := getRecord(tx, rec.RunID, idx.OutcomeSeq)
		if err != nil {
			return Record{}, false, err
		}
		if bytes.Equal(outcome.Payload, rec.Payload) {
			return outcome, true, nil
		}
		return Record{}, false, fmt.Errorf("%w: step %s", ErrOutcomeConflict, rec.StepID)

	case rec.Kind == KindStepCompleted:
		if idx.CompletedSeq < 0 {
			return Record{}, false, nil
		}
		completed, err := getRecord(tx, rec.RunID, idx.CompletedSeq)
		if err != nil {
			return Record{}, false, err
		}
		if bytes.Equal(completed.Payload, rec.Payload) {
			return completed, true, nil
		}
		return Record{}, false, fmt.Errorf("%w: step %s already completed with a different output",
			ErrDivergence, rec.StepID)

	case rec.Kind == KindStepFailed:
		for _, f := range idx.Failures {
			if f.Attempt != rec.Attempt {
				continue
			}
			failed, err := getRecord(tx, rec.RunID, f.Seq)
			if err != nil {
				return Record{}, false, err
			}
			if bytes.Equal(failed.Payload, rec.Payload) {
				return failed, true, nil
			}
			return Record{}, false, fmt.Errorf("%w: step %s attempt %d already failed with a different error",
				ErrDivergence, rec.StepID, rec.Attempt)
		}
		return Record{}, false, nil

	case rec.Kind.isTerminal():
		if run.Status == RunStatusRunning {
			return Record{}, false, nil
		}
		// The terminal record is the last record in the journal:
		// nothing appends after it.
		terminal, err := getRecord(tx, rec.RunID, run.NextSeq-1)
		if err != nil {
			return Record{}, false, err
		}
		return terminal, true, nil
	}
	return Record{}, false, nil
}

func applyToStepIndex(idx *stepIndex, rec Record) {
	if idx.Name == "" {
		idx.Name = rec.Name
	}
	if idx.InputHash == "" {
		idx.InputHash = rec.InputHash
	}
	if rec.Attempt > idx.Attempts {
		idx.Attempts = rec.Attempt
	}
	switch {
	case rec.Kind.isIntent():
		idx.IntentSeq = rec.Seq
		// A new intent after a failed_no_effect outcome starts a
		// fresh reconciliation cycle for the step.
		idx.OutcomeSeq = -1
	case rec.Kind.isOutcome():
		idx.OutcomeSeq = rec.Seq
	case rec.Kind == KindStepCompleted:
		idx.CompletedSeq = rec.Seq
	case rec.Kind == KindStepFailed:
		idx.Failures = append(idx.Failures, failureIndex{Attempt: rec.Attempt, Seq: rec.Seq})
	}
}

// outcomeStatus reads the status field of a tool outcome payload.
// LLM completions carry no status and count as succeeded.
func outcomeStatus(rec Record) string {
	if rec.Kind == KindLLMCompleted {
		return OutcomeSucceeded
	}
	var payload struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Payload, &payload); err != nil || payload.Status == "" {
		return OutcomeSucceeded
	}
	return payload.Status
}

func effectEpoch(rec Record) int {
	var payload struct {
		EffectEpoch int `json:"effect_epoch"`
	}
	if err := json.Unmarshal(rec.Payload, &payload); err != nil {
		return 0
	}
	return payload.EffectEpoch
}

// GetRun returns the run state, or ErrRunNotFound.
func (s *Store) GetRun(runID string) (RunState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var state RunState
	err := s.db.View(func(tx *bbolt.Tx) error {
		run, err := getRun(tx, runID)
		if err != nil {
			return err
		}
		state = run.state()
		return nil
	})
	return state, err
}

// GetJournal returns records for a run in seq order, starting after
// afterSeq (exclusive; pass -1 for the start). A limit of 0 or less
// returns the rest of the journal. hasMore reports whether records
// remain beyond the returned page.
func (s *Store) GetJournal(runID string, afterSeq int64, limit int) (records []Record, hasMore bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	err = s.db.View(func(tx *bbolt.Tx) error {
		if _, err := getRun(tx, runID); err != nil {
			return err
		}
		prefix := append([]byte(runID), 0)
		cursor := tx.Bucket(bucketJournal).Cursor()
		for k, v := cursor.Seek(journalKey(runID, afterSeq+1)); k != nil && bytes.HasPrefix(k, prefix); k, v = cursor.Next() {
			if limit > 0 && len(records) == limit {
				hasMore = true
				return nil
			}
			var rec Record
			if err := json.Unmarshal(v, &rec); err != nil {
				return fmt.Errorf("journal: decode record: %w", err)
			}
			records = append(records, rec)
		}
		return nil
	})
	return records, hasMore, err
}

// LookupIdempotencyKey returns the record that first used a key:
// a RUN_STARTED record for a start key, or an intent record for a
// tool or LLM key. found is false if the key was never used.
func (s *Store) LookupIdempotencyKey(key string) (rec Record, found bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	err = s.db.View(func(tx *bbolt.Tx) error {
		ptr, err := getIdempotencyPointer(tx, key)
		if err != nil || ptr == nil {
			return err
		}
		rec, err = getRecord(tx, ptr.RunID, ptr.Seq)
		found = err == nil
		return err
	})
	return rec, found, err
}

// StepState returns the reconciliation state of one step. A step
// with no records reports StateNotStarted; an unknown run is
// ErrRunNotFound.
func (s *Store) StepState(runID, stepID string) (StepState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var state StepState
	err := s.db.View(func(tx *bbolt.Tx) error {
		if _, err := getRun(tx, runID); err != nil {
			return err
		}
		idx, err := getStepIndex(tx, runID, stepID)
		if err != nil {
			return err
		}
		state, err = s.resolveStepState(tx, runID, stepID, idx)
		return err
	})
	return state, err
}

// PendingIntents returns every step in the run with a journaled
// intent and no outcome, in step ID order. These are exactly the
// steps resume must reconcile by idempotency key before executing
// anything.
func (s *Store) PendingIntents(runID string) ([]StepState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var pending []StepState
	err := s.db.View(func(tx *bbolt.Tx) error {
		if _, err := getRun(tx, runID); err != nil {
			return err
		}
		prefix := append([]byte(runID), 0)
		cursor := tx.Bucket(bucketSteps).Cursor()
		for k, v := cursor.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = cursor.Next() {
			idx := newStepIndex()
			if err := json.Unmarshal(v, idx); err != nil {
				return fmt.Errorf("journal: decode step index: %w", err)
			}
			if idx.IntentSeq < 0 || idx.OutcomeSeq >= 0 {
				continue
			}
			stepID := string(k[len(prefix):])
			state, err := s.resolveStepState(tx, runID, stepID, idx)
			if err != nil {
				return err
			}
			pending = append(pending, state)
		}
		return nil
	})
	return pending, err
}

func (s *Store) resolveStepState(tx *bbolt.Tx, runID, stepID string, idx *stepIndex) (StepState, error) {
	state := StepState{RunID: runID, StepID: stepID, State: StateNotStarted}
	if idx == nil {
		return state, nil
	}
	state.Name = idx.Name
	state.InputHash = idx.InputHash
	state.Attempts = idx.Attempts
	load := func(seq int64) (*Record, error) {
		if seq < 0 {
			return nil, nil
		}
		rec, err := getRecord(tx, runID, seq)
		if err != nil {
			return nil, err
		}
		return &rec, nil
	}
	var err error
	if state.Intent, err = load(idx.IntentSeq); err != nil {
		return state, err
	}
	if state.Outcome, err = load(idx.OutcomeSeq); err != nil {
		return state, err
	}
	if state.Completed, err = load(idx.CompletedSeq); err != nil {
		return state, err
	}
	if len(idx.Failures) > 0 {
		if state.LastFailure, err = load(idx.Failures[len(idx.Failures)-1].Seq); err != nil {
			return state, err
		}
	}
	if state.Intent != nil {
		state.EffectEpoch = effectEpoch(*state.Intent)
	}
	switch {
	case state.Outcome != nil:
		state.State = StateOutcomeRecorded
		state.OutcomeStatus = outcomeStatus(*state.Outcome)
	case state.Intent != nil:
		state.State = StateIntentPending
	case state.Completed != nil:
		state.State = StateCompleted
	case state.LastFailure != nil:
		state.State = StateFailed
	}
	return state, nil
}

// AcquireLease grants ownership of a run to owner and returns the
// fencing token the owner must present on every append. The token
// increments on every grant, so a previous owner's appends are
// rejected even if it wakes up later. Acquisition fails with
// ErrLeaseHeld while another owner's lease is unexpired; the same
// owner may always re-acquire, which fences its previous
// incarnation.
func (s *Store) AcquireLease(runID, owner string, duration time.Duration) (token int64, expiresAt time.Time, err error) {
	return s.AcquireLeaseAt(runID, owner, duration, s.now())
}

// AcquireLeaseAt is AcquireLease with an explicit apply time. Lease
// expiry is computed from at, never from a replica's wall clock, so
// the grant decision is deterministic across the Raft cluster.
func (s *Store) AcquireLeaseAt(runID, owner string, duration time.Duration, at time.Time) (token int64, expiresAt time.Time, err error) {
	token, expiresAt, _, err = s.acquireLeaseAt(0, runID, owner, duration, at)
	return token, expiresAt, err
}

func (s *Store) acquireLeaseAt(index uint64, runID, owner string, duration time.Duration, at time.Time) (token int64, expiresAt time.Time, applied bool, err error) {
	if s.alreadyApplied(index) {
		return 0, time.Time{}, false, nil
	}
	if owner == "" {
		_, applied, markErr := s.markApplied(index, fmt.Errorf("%w: lease owner is required", ErrInvalidRecord))
		if markErr != nil {
			return 0, time.Time{}, false, markErr
		}
		if !applied {
			return 0, time.Time{}, false, nil
		}
		return 0, time.Time{}, true, fmt.Errorf("%w: lease owner is required", ErrInvalidRecord)
	}
	applied, err = s.applyOnce(index, func(tx *bbolt.Tx) error {
		run, err := getRun(tx, runID)
		if err != nil {
			return err
		}
		now := at.UTC()
		if run.LeaseOwner != "" && run.LeaseOwner != owner && now.Before(run.LeaseExpiresAt) {
			return fmt.Errorf("%w: %q until %s", ErrLeaseHeld, run.LeaseOwner, run.LeaseExpiresAt.Format(time.RFC3339))
		}
		run.LeaseOwner = owner
		run.FencingToken++
		run.LeaseExpiresAt = now.Add(duration)
		run.UpdatedAt = now
		token = run.FencingToken
		expiresAt = run.LeaseExpiresAt
		return putRun(tx, run)
	})
	return token, expiresAt, applied, err
}

// RenewLease extends the current owner's lease. The fencing token
// does not change.
func (s *Store) RenewLease(runID, owner string, token int64, duration time.Duration) (time.Time, error) {
	return s.RenewLeaseAt(runID, owner, token, duration, s.now())
}

// RenewLeaseAt is RenewLease with an explicit apply time, for the
// Raft FSM.
func (s *Store) RenewLeaseAt(runID, owner string, token int64, duration time.Duration, at time.Time) (time.Time, error) {
	expiresAt, _, err := s.renewLeaseAt(0, runID, owner, token, duration, at)
	return expiresAt, err
}

func (s *Store) renewLeaseAt(index uint64, runID, owner string, token int64, duration time.Duration, at time.Time) (time.Time, bool, error) {
	if s.alreadyApplied(index) {
		return time.Time{}, false, nil
	}
	var expiresAt time.Time
	applied, err := s.applyOnce(index, func(tx *bbolt.Tx) error {
		run, err := getRun(tx, runID)
		if err != nil {
			return err
		}
		if run.LeaseOwner != owner || run.FencingToken != token {
			return fmt.Errorf("%w: renew by %q token %d, run owner %q token %d",
				ErrStaleFencingToken, owner, token, run.LeaseOwner, run.FencingToken)
		}
		now := at.UTC()
		run.LeaseExpiresAt = now.Add(duration)
		run.UpdatedAt = now
		expiresAt = run.LeaseExpiresAt
		return putRun(tx, run)
	})
	return expiresAt, applied, err
}

// ReleaseLease gives up ownership. The fencing token stays where it
// is; the next grant increments it, and appends are rejected in the
// gap (see checkFencing).
func (s *Store) ReleaseLease(runID, owner string, token int64) error {
	return s.ReleaseLeaseAt(runID, owner, token, s.now())
}

// ReleaseLeaseAt is ReleaseLease with an explicit apply time, for
// the Raft FSM.
func (s *Store) ReleaseLeaseAt(runID, owner string, token int64, at time.Time) error {
	_, err := s.releaseLeaseAt(0, runID, owner, token, at)
	return err
}

func (s *Store) releaseLeaseAt(index uint64, runID, owner string, token int64, at time.Time) (bool, error) {
	if s.alreadyApplied(index) {
		return false, nil
	}
	return s.applyOnce(index, func(tx *bbolt.Tx) error {
		run, err := getRun(tx, runID)
		if err != nil {
			return err
		}
		if run.LeaseOwner != owner || run.FencingToken != token {
			return fmt.Errorf("%w: release by %q token %d, run owner %q token %d",
				ErrStaleFencingToken, owner, token, run.LeaseOwner, run.FencingToken)
		}
		run.LeaseOwner = ""
		run.LeaseExpiresAt = time.Time{}
		run.UpdatedAt = at.UTC()
		return putRun(tx, run)
	})
}
