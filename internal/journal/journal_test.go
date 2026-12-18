package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func mustStartRun(t *testing.T, store *Store, runID string) AppendResult {
	t.Helper()
	res, err := store.StartRun(StartRunRequest{
		RunID:               runID,
		StartIdempotencyKey: "start-" + runID,
		AgentName:           "research-agent",
		CodeVersion:         "test",
		Input:               json.RawMessage(`{"topic":"raft"}`),
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	return res
}

func toolIntent(runID, stepID, key, hash string) Record {
	return Record{
		RunID:          runID,
		StepID:         stepID,
		Kind:           KindToolIntent,
		Name:           "send_email",
		InputHash:      hash,
		IdempotencyKey: key,
		Payload:        json.RawMessage(`{"tool_name":"send_email","effect_epoch":0,"arguments":{"to":"a@example.com"}}`),
	}
}

func toolOutcome(runID, stepID, key, payload string) Record {
	return Record{
		RunID:          runID,
		StepID:         stepID,
		Kind:           KindToolOutcome,
		Name:           "send_email",
		IdempotencyKey: key,
		Payload:        json.RawMessage(payload),
	}
}

func TestJournalOrderingAndPagination(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")

	key := DeriveIdempotencyKey("run-1", "1/tool/0", "send_email", 0)
	hash, err := HashValue(map[string]any{"to": "a@example.com"})
	if err != nil {
		t.Fatal(err)
	}
	appends := []Record{
		{RunID: "run-1", StepID: "0", Kind: KindStepCompleted, Name: "plan", InputHash: "h0", Payload: json.RawMessage(`{"output":"outline"}`)},
		toolIntent("run-1", "1", key, hash),
		toolOutcome("run-1", "1", key, `{"status":"succeeded","result":{"id":"msg-1"}}`),
		{RunID: "run-1", Kind: KindRunCompleted, Payload: json.RawMessage(`{"output":"done"}`)},
	}
	for i, rec := range appends {
		res, err := store.Append(rec)
		if err != nil {
			t.Fatalf("Append %d (%s): %v", i, rec.Kind, err)
		}
		if res.Deduplicated {
			t.Fatalf("Append %d (%s): unexpected deduplicated", i, rec.Kind)
		}
		if want := int64(i + 1); res.Record.Seq != want {
			t.Fatalf("Append %d: seq = %d, want %d", i, res.Record.Seq, want)
		}
	}

	records, hasMore, err := store.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if hasMore {
		t.Fatal("hasMore = true for full journal read")
	}
	wantKinds := []Kind{KindRunStarted, KindStepCompleted, KindToolIntent, KindToolOutcome, KindRunCompleted}
	if len(records) != len(wantKinds) {
		t.Fatalf("journal length = %d, want %d", len(records), len(wantKinds))
	}
	for i, rec := range records {
		if rec.Seq != int64(i) || rec.Kind != wantKinds[i] {
			t.Fatalf("record %d = seq %d kind %s, want seq %d kind %s", i, rec.Seq, rec.Kind, i, wantKinds[i])
		}
	}

	page, hasMore, err := store.GetJournal("run-1", -1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 2 || !hasMore || page[1].Seq != 1 {
		t.Fatalf("first page = %d records hasMore=%v, want 2 records hasMore=true", len(page), hasMore)
	}
	rest, hasMore, err := store.GetJournal("run-1", page[1].Seq, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 3 || hasMore || rest[0].Seq != 2 {
		t.Fatalf("rest = %d records hasMore=%v first seq %d, want 3/false/2", len(rest), hasMore, rest[0].Seq)
	}

	run, err := store.GetRun("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != RunStatusCompleted || run.JournalLength != 5 {
		t.Fatalf("run = status %s length %d, want completed/5", run.Status, run.JournalLength)
	}
}

func TestRestartRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	mustStartRun(t, store, "run-1")
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	intent, err := store.Append(toolIntent("run-1", "0", key, "hash-0"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen on the same BoltDB file, as a restarted coordinator
	// would. The intent-without-outcome must survive intact.
	store, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	records, _, err := store.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[1].Kind != KindToolIntent || records[1].Seq != intent.Record.Seq {
		t.Fatalf("journal after restart = %+v", records)
	}
	pending, err := store.PendingIntents("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].StepID != "0" || pending[0].State != StateIntentPending {
		t.Fatalf("pending after restart = %+v", pending)
	}
	found, ok, err := store.LookupIdempotencyKey(key)
	if err != nil || !ok {
		t.Fatalf("LookupIdempotencyKey after restart: ok=%v err=%v", ok, err)
	}
	if found.Seq != intent.Record.Seq || found.Kind != KindToolIntent {
		t.Fatalf("lookup returned seq %d kind %s, want the intent", found.Seq, found.Kind)
	}

	// Seq continues where it left off, no reuse after restart.
	outcome, err := store.Append(toolOutcome("run-1", "0", key, `{"status":"succeeded","reconciled":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Record.Seq != 2 {
		t.Fatalf("outcome seq after restart = %d, want 2", outcome.Record.Seq)
	}
}

func TestDuplicateIntentSameKeyReturnsStored(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)

	first, err := store.Append(toolIntent("run-1", "0", key, "hash-0"))
	if err != nil {
		t.Fatal(err)
	}
	// Retry after a lost acknowledgement: identical intent.
	retry, err := store.Append(toolIntent("run-1", "0", key, "hash-0"))
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Deduplicated {
		t.Fatal("duplicate intent not marked deduplicated")
	}
	if retry.Record.Seq != first.Record.Seq {
		t.Fatalf("duplicate intent returned seq %d, want stored seq %d", retry.Record.Seq, first.Record.Seq)
	}
	run, err := store.GetRun("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if run.JournalLength != 2 {
		t.Fatalf("journal length = %d, want 2 (no duplicate record)", run.JournalLength)
	}

	// Same step and key but a different input hash is divergence,
	// not a retry.
	if _, err := store.Append(toolIntent("run-1", "0", key, "hash-DIFFERENT")); !errors.Is(err, ErrDivergence) {
		t.Fatalf("divergent intent err = %v, want ErrDivergence", err)
	}
	// Same step, different key, no outcome yet: also divergence.
	otherKey := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 1)
	if _, err := store.Append(toolIntent("run-1", "0", otherKey, "hash-0")); !errors.Is(err, ErrDivergence) {
		t.Fatalf("rekeyed intent err = %v, want ErrDivergence", err)
	}
	// The same key on a different step is an idempotency conflict.
	if _, err := store.Append(toolIntent("run-1", "1", key, "hash-1")); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("key reuse err = %v, want ErrIdempotencyConflict", err)
	}
}

func TestReconciliationStates(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")

	state, err := store.StepState("run-1", "0")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != StateNotStarted {
		t.Fatalf("fresh step state = %s, want %s", state.State, StateNotStarted)
	}

	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	if _, err := store.Append(toolIntent("run-1", "0", key, "hash-0")); err != nil {
		t.Fatal(err)
	}
	state, err = store.StepState("run-1", "0")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != StateIntentPending || state.Intent == nil || state.Outcome != nil {
		t.Fatalf("after intent: %+v", state)
	}
	pending, err := store.PendingIntents("run-1")
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending = %v, err = %v", pending, err)
	}

	if _, err := store.Append(toolOutcome("run-1", "0", key, `{"status":"succeeded","result":{"id":"msg-1"}}`)); err != nil {
		t.Fatal(err)
	}
	state, err = store.StepState("run-1", "0")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != StateOutcomeRecorded || state.OutcomeStatus != OutcomeSucceeded {
		t.Fatalf("after outcome: state %s status %s", state.State, state.OutcomeStatus)
	}
	pending, err = store.PendingIntents("run-1")
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after outcome = %v, err = %v", pending, err)
	}

	// Definitive failure: outcome proves no effect, so a retry with
	// an incremented effect epoch and a fresh key is a new intent.
	key1 := DeriveIdempotencyKey("run-1", "1/tool/0", "send_email", 0)
	if _, err := store.Append(toolIntent("run-1", "1", key1, "hash-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(toolOutcome("run-1", "1", key1, `{"status":"failed_no_effect","error_type":"validation"}`)); err != nil {
		t.Fatal(err)
	}
	state, err = store.StepState("run-1", "1")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != StateOutcomeRecorded || state.OutcomeStatus != OutcomeFailedNoEffect {
		t.Fatalf("after failed_no_effect: state %s status %s", state.State, state.OutcomeStatus)
	}
	key2 := DeriveIdempotencyKey("run-1", "1/tool/0", "send_email", 1)
	retryIntent := toolIntent("run-1", "1", key2, "hash-1")
	retryIntent.Attempt = 2
	retryIntent.Payload = json.RawMessage(`{"tool_name":"send_email","effect_epoch":1,"arguments":{"to":"a@example.com"}}`)
	res, err := store.Append(retryIntent)
	if err != nil {
		t.Fatalf("retry intent after failed_no_effect: %v", err)
	}
	if res.Deduplicated {
		t.Fatal("retry intent after failed_no_effect marked deduplicated")
	}
	state, err = store.StepState("run-1", "1")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != StateIntentPending || state.EffectEpoch != 1 || state.Attempts != 2 {
		t.Fatalf("after epoch retry: state %s epoch %d attempts %d", state.State, state.EffectEpoch, state.Attempts)
	}

	// Pure step completion and failure states.
	if _, err := store.Append(Record{RunID: "run-1", StepID: "2", Kind: KindStepCompleted, Name: "plan", InputHash: "h2", Payload: json.RawMessage(`{"output":1}`)}); err != nil {
		t.Fatal(err)
	}
	state, _ = store.StepState("run-1", "2")
	if state.State != StateCompleted {
		t.Fatalf("pure step state = %s, want %s", state.State, StateCompleted)
	}
	if _, err := store.Append(Record{RunID: "run-1", StepID: "3", Kind: KindStepFailed, Name: "flaky", InputHash: "h3", Payload: json.RawMessage(`{"error_type":"boom","retryable":true}`)}); err != nil {
		t.Fatal(err)
	}
	state, _ = store.StepState("run-1", "3")
	if state.State != StateFailed || state.LastFailure == nil {
		t.Fatalf("failed step state = %s", state.State)
	}
}

func TestOutcomeRules(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)

	// Outcome with no intent.
	if _, err := store.Append(toolOutcome("run-1", "0", key, `{"status":"succeeded"}`)); !errors.Is(err, ErrNoIntent) {
		t.Fatalf("outcome without intent err = %v, want ErrNoIntent", err)
	}
	if _, err := store.Append(toolIntent("run-1", "0", key, "hash-0")); err != nil {
		t.Fatal(err)
	}
	// Outcome under the wrong key.
	if _, err := store.Append(toolOutcome("run-1", "0", "relay:v1:wrong", `{"status":"succeeded"}`)); !errors.Is(err, ErrDivergence) {
		t.Fatalf("outcome wrong key err = %v, want ErrDivergence", err)
	}
	first, err := store.Append(toolOutcome("run-1", "0", key, `{"status":"succeeded","result":{"id":"msg-1"}}`))
	if err != nil {
		t.Fatal(err)
	}
	// Identical retry deduplicates; a conflicting outcome is
	// rejected and the first writer wins.
	retry, err := store.Append(toolOutcome("run-1", "0", key, `{"result":{"id":"msg-1"},"status":"succeeded"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Deduplicated || retry.Record.Seq != first.Record.Seq {
		t.Fatalf("outcome retry = dedup %v seq %d, want true/%d", retry.Deduplicated, retry.Record.Seq, first.Record.Seq)
	}
	if _, err := store.Append(toolOutcome("run-1", "0", key, `{"status":"succeeded","result":{"id":"msg-2"}}`)); !errors.Is(err, ErrOutcomeConflict) {
		t.Fatalf("conflicting outcome err = %v, want ErrOutcomeConflict", err)
	}
	state, err := store.StepState("run-1", "0")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(state.Outcome.Payload), "msg-1") {
		t.Fatalf("stored outcome = %s, want first writer msg-1", state.Outcome.Payload)
	}
}

func TestStartRunDeduplication(t *testing.T) {
	store := openTestStore(t)
	first := mustStartRun(t, store, "run-1")

	retry, err := store.StartRun(StartRunRequest{
		RunID:               "run-1",
		StartIdempotencyKey: "start-run-1",
		AgentName:           "research-agent",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Deduplicated || retry.Record.Seq != first.Record.Seq || retry.Record.RunID != "run-1" {
		t.Fatalf("start retry = %+v", retry)
	}
	// Same run ID under a different start key is an error, not a
	// second run.
	if _, err := store.StartRun(StartRunRequest{RunID: "run-1", StartIdempotencyKey: "other"}); !errors.Is(err, ErrRunExists) {
		t.Fatalf("restart with new key err = %v, want ErrRunExists", err)
	}
	// The start key resolves through the idempotency index.
	rec, ok, err := store.LookupIdempotencyKey("start-run-1")
	if err != nil || !ok || rec.Kind != KindRunStarted {
		t.Fatalf("start key lookup: ok=%v kind=%s err=%v", ok, rec.Kind, err)
	}
	if _, ok, err := store.LookupIdempotencyKey("never-used"); err != nil || ok {
		t.Fatalf("unused key lookup: ok=%v err=%v", ok, err)
	}
}

func TestTerminalRunRules(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")
	terminal, err := store.Append(Record{RunID: "run-1", Kind: KindRunCompleted, Payload: json.RawMessage(`{"output":"done"}`)})
	if err != nil {
		t.Fatal(err)
	}
	// A second terminal append returns the stored terminal record.
	again, err := store.Append(Record{RunID: "run-1", Kind: KindRunFailed, Payload: json.RawMessage(`{"error_type":"late"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if !again.Deduplicated || again.Record.Seq != terminal.Record.Seq || again.Record.Kind != KindRunCompleted {
		t.Fatalf("second terminal = %+v", again)
	}
	// New step records after terminal are rejected.
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	if _, err := store.Append(toolIntent("run-1", "0", key, "hash-0")); !errors.Is(err, ErrRunTerminal) {
		t.Fatalf("append after terminal err = %v, want ErrRunTerminal", err)
	}
}

func TestLeaseFencing(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	store, err := open(filepath.Join(t.TempDir(), "journal.db"), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	mustStartRun(t, store, "run-1")

	token, _, err := store.AcquireLease("run-1", "owner-a", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if token != 1 {
		t.Fatalf("first fencing token = %d, want 1", token)
	}
	// Another owner cannot take an unexpired lease.
	if _, _, err := store.AcquireLease("run-1", "owner-b", 10*time.Second); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("acquire while held err = %v, want ErrLeaseHeld", err)
	}
	// Appends without the token are fenced out; with it they land.
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	if _, err := store.Append(toolIntent("run-1", "0", key, "hash-0")); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("append without token err = %v, want ErrStaleFencingToken", err)
	}
	intent := toolIntent("run-1", "0", key, "hash-0")
	intent.FencingToken = token
	if _, err := store.Append(intent); err != nil {
		t.Fatalf("append with token: %v", err)
	}

	// Lease expires; owner-b takes over with a higher token and the
	// old owner's appends are rejected.
	now = now.Add(11 * time.Second)
	token2, _, err := store.AcquireLease("run-1", "owner-b", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if token2 != 2 {
		t.Fatalf("takeover token = %d, want 2", token2)
	}
	stale := toolOutcome("run-1", "0", key, `{"status":"succeeded"}`)
	stale.FencingToken = token
	if _, err := store.Append(stale); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("stale owner append err = %v, want ErrStaleFencingToken", err)
	}
	outcome := toolOutcome("run-1", "0", key, `{"status":"succeeded","reconciled":true}`)
	outcome.FencingToken = token2
	if _, err := store.Append(outcome); err != nil {
		t.Fatalf("new owner outcome: %v", err)
	}

	// After release, appends are rejected until a new lease grant.
	if err := store.ReleaseLease("run-1", "owner-b", token2); err != nil {
		t.Fatal(err)
	}
	rec := Record{RunID: "run-1", StepID: "1", Kind: KindStepCompleted, Name: "plan", InputHash: "h1", FencingToken: token2, Payload: json.RawMessage(`{"output":1}`)}
	if _, err := store.Append(rec); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("append after release err = %v, want ErrStaleFencingToken", err)
	}
}

func TestValidation(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")

	big := Record{RunID: "run-1", StepID: "0", Kind: KindStepCompleted, Name: "big", InputHash: "h",
		Payload: json.RawMessage(`"` + strings.Repeat("x", MaxPayloadBytes) + `"`)}
	if _, err := store.Append(big); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("oversize payload err = %v, want ErrPayloadTooLarge", err)
	}
	badJSON := Record{RunID: "run-1", StepID: "0", Kind: KindStepCompleted, Name: "bad", InputHash: "h",
		Payload: json.RawMessage(`{not json`)}
	if _, err := store.Append(badJSON); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("invalid JSON payload err = %v, want ErrInvalidRecord", err)
	}
	if _, err := store.Append(Record{RunID: "nope", StepID: "0", Kind: KindStepCompleted, Payload: json.RawMessage(`{}`)}); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run err = %v, want ErrRunNotFound", err)
	}
	if _, err := store.Append(Record{RunID: "run-1", StepID: "0", Kind: KindToolIntent, Name: "send_email"}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("intent without key/hash err = %v, want ErrInvalidRecord", err)
	}
}

func TestConcurrentDuplicateIntents(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")
	key := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)

	const writers = 16
	results := make(chan AppendResult, writers)
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := store.Append(toolIntent("run-1", "0", key, "hash-0"))
			results <- res
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent append: %v", err)
		}
	}
	stored, deduped := 0, 0
	for res := range results {
		if res.Record.Seq != 1 {
			t.Fatalf("concurrent intent seq = %d, want 1 for every caller", res.Record.Seq)
		}
		if res.Deduplicated {
			deduped++
		} else {
			stored++
		}
	}
	if stored != 1 || deduped != writers-1 {
		t.Fatalf("stored=%d deduped=%d, want 1/%d", stored, deduped, writers-1)
	}
}

func TestConcurrentDistinctStepsGaplessSeq(t *testing.T) {
	store := openTestStore(t)
	mustStartRun(t, store, "run-1")

	const writers = 32
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := store.Append(Record{
				RunID: "run-1", StepID: fmt.Sprint(i), Kind: KindStepCompleted,
				Name: "step", InputHash: fmt.Sprintf("h%d", i),
				Payload: json.RawMessage(`{"output":true}`),
			})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent append: %v", err)
		}
	}
	records, _, err := store.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != writers+1 {
		t.Fatalf("journal length = %d, want %d", len(records), writers+1)
	}
	for i, rec := range records {
		if rec.Seq != int64(i) {
			t.Fatalf("record %d has seq %d, journal is not gapless", i, rec.Seq)
		}
	}
}

func TestDeriveIdempotencyKeyAndHashing(t *testing.T) {
	k1 := DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	if k1 != DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0) {
		t.Fatal("key derivation is not deterministic")
	}
	if !strings.HasPrefix(k1, "relay:v1:") {
		t.Fatalf("key %q missing relay:v1: prefix", k1)
	}
	// Identity, not arguments: a different step, tool, run, or epoch
	// is a different logical call and gets a different key.
	for _, other := range []string{
		DeriveIdempotencyKey("run-1", "1/tool/0", "send_email", 0),
		DeriveIdempotencyKey("run-1", "0/tool/0", "charge_card", 0),
		DeriveIdempotencyKey("run-2", "0/tool/0", "send_email", 0),
		DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 1),
	} {
		if other == k1 {
			t.Fatal("distinct logical calls derived the same key")
		}
	}

	// Canonical hashing ignores object key order and whitespace.
	h1, err := HashInput(json.RawMessage(`{"b":2,"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	h2, err := HashInput(json.RawMessage(`{ "a" : 1, "b" : 2 }`))
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatal("canonical hash depends on key order or whitespace")
	}
}
