package journal

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestDeterministicApplyTimes pins the Raft FSM contract: the same
// operations applied with the same explicit times on two stores
// produce identical records and lease state, so replicas cannot
// diverge on wall-clock stamps.
func TestDeterministicApplyTimes(t *testing.T) {
	at := time.Date(2026, 12, 23, 17, 0, 0, 0, time.UTC)
	apply := func(store *Store) ([]Record, RunState) {
		if _, err := store.StartRunAt(StartRunRequest{
			RunID:               "run-1",
			StartIdempotencyKey: "start-run-1",
			AgentName:           "research-agent",
			Input:               json.RawMessage(`{"topic":"raft"}`),
		}, at); err != nil {
			t.Fatalf("StartRunAt: %v", err)
		}
		token, expires, err := store.AcquireLeaseAt("run-1", "worker-1", 30*time.Second, at.Add(time.Second))
		if err != nil {
			t.Fatalf("AcquireLeaseAt: %v", err)
		}
		if !expires.Equal(at.Add(31 * time.Second)) {
			t.Fatalf("lease expiry = %v, want %v", expires, at.Add(31*time.Second))
		}
		intent := toolIntent("run-1", "0", "key-0", "hash-0")
		intent.FencingToken = token
		if _, err := store.AppendAt(intent, at.Add(2*time.Second)); err != nil {
			t.Fatalf("AppendAt intent: %v", err)
		}
		records, _, err := store.GetJournal("run-1", -1, 0)
		if err != nil {
			t.Fatalf("GetJournal: %v", err)
		}
		state, err := store.GetRun("run-1")
		if err != nil {
			t.Fatalf("GetRun: %v", err)
		}
		return records, state
	}

	recordsA, stateA := apply(openTestStore(t))
	recordsB, stateB := apply(openTestStore(t))
	if !reflect.DeepEqual(recordsA, recordsB) {
		t.Fatalf("records diverge across replicas:\nA %+v\nB %+v", recordsA, recordsB)
	}
	if stateA != stateB {
		t.Fatalf("run state diverges across replicas:\nA %+v\nB %+v", stateA, stateB)
	}
}

// TestSnapshotRestore covers the FSM snapshot path: a snapshot taken
// mid-run restores into another store with the full journal, and
// restoring over a store that has moved on rolls it back to the
// snapshot.
func TestSnapshotRestore(t *testing.T) {
	source := openTestStore(t)
	mustStartRun(t, source, "run-1")
	if _, err := source.Append(toolIntent("run-1", "0", "key-0", "hash-0")); err != nil {
		t.Fatalf("Append intent: %v", err)
	}

	var buf bytes.Buffer
	if err := source.Snapshot(&buf); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if buf.Len() == 0 {
		t.Fatal("snapshot is empty")
	}

	// Restore into a fresh store: journal and idempotency index
	// arrive intact.
	fresh := openTestStore(t)
	if err := fresh.Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore into fresh store: %v", err)
	}
	records, _, err := fresh.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatalf("GetJournal after restore: %v", err)
	}
	if len(records) != 2 || records[1].Kind != KindToolIntent {
		t.Fatalf("restored journal = %+v, want RUN_STARTED + TOOL_INTENT", records)
	}
	if _, found, err := fresh.LookupIdempotencyKey("key-0"); err != nil || !found {
		t.Fatalf("LookupIdempotencyKey after restore: found=%v err=%v", found, err)
	}

	// Move the source on, then restore the old snapshot over it.
	if _, err := source.Append(toolOutcome("run-1", "0", "key-0",
		`{"status":"succeeded","result":{"id":"msg-1"}}`)); err != nil {
		t.Fatalf("Append outcome: %v", err)
	}
	if err := source.Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore over moved-on store: %v", err)
	}
	state, err := source.GetRun("run-1")
	if err != nil {
		t.Fatalf("GetRun after restore: %v", err)
	}
	if state.JournalLength != 2 {
		t.Fatalf("journal length after restore = %d, want 2", state.JournalLength)
	}
	// The restored store still accepts appends at the next seq.
	res, err := source.Append(toolOutcome("run-1", "0", "key-0",
		`{"status":"succeeded","result":{"id":"msg-1"}}`))
	if err != nil {
		t.Fatalf("Append after restore: %v", err)
	}
	if res.Record.Seq != 2 {
		t.Fatalf("append after restore seq = %d, want 2", res.Record.Seq)
	}
}

// TestApplyOperationOnceReplay pins the restart-replay contract:
// hashicorp/raft replays the log to the FSM when a node restarts
// without a snapshot, so re-applying the same log indexes must not
// re-grant leases, duplicate records, or flip a failed acquire into
// a grant against later state.
func TestApplyOperationOnceReplay(t *testing.T) {
	store := openTestStore(t)
	at := time.Date(2026, 12, 23, 17, 0, 0, 0, time.UTC)
	ops := []Operation{
		{Kind: OpStartRun, StartRun: &StartRunRequest{
			RunID: "run-1", StartIdempotencyKey: "start-run-1", AgentName: "research-agent",
		}},
		{Kind: OpAcquireLease, Lease: &LeaseOperation{RunID: "run-1", Owner: "worker-1", Duration: 30 * time.Second}},
		// Fails: worker-1 holds the lease. Replay must not grant it
		// later, after the release below.
		{Kind: OpAcquireLease, Lease: &LeaseOperation{RunID: "run-1", Owner: "worker-2", Duration: 30 * time.Second}},
		{Kind: OpAppend, Record: func() *Record {
			rec := toolIntent("run-1", "0", "key-0", "hash-0")
			rec.FencingToken = 1
			return &rec
		}()},
		{Kind: OpReleaseLease, Lease: &LeaseOperation{RunID: "run-1", Owner: "worker-1", Token: 1}},
	}
	for i, op := range ops {
		index := uint64(i + 1)
		_, applied, err := store.ApplyOperationOnce(index, op, at.Add(time.Duration(i)*time.Second))
		if !applied {
			t.Fatalf("op %d (%s) not applied", index, op.Kind)
		}
		if i == 2 {
			if err == nil {
				t.Fatal("conflicting acquire unexpectedly succeeded")
			}
		} else if err != nil {
			t.Fatalf("op %d (%s): %v", index, op.Kind, err)
		}
	}
	before, err := store.GetRun("run-1")
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if before.FencingToken != 1 || before.LeaseOwner != "" || before.JournalLength != 2 {
		t.Fatalf("state before replay = %+v, want token 1, no owner, journal 2", before)
	}

	// Replay the whole log, as a restart without a snapshot does.
	for i, op := range ops {
		index := uint64(i + 1)
		_, applied, err := store.ApplyOperationOnce(index, op, at.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatalf("replay op %d (%s): %v", index, op.Kind, err)
		}
		if applied {
			t.Fatalf("replay op %d (%s) applied again", index, op.Kind)
		}
	}
	after, err := store.GetRun("run-1")
	if err != nil {
		t.Fatalf("GetRun after replay: %v", err)
	}
	if after != before {
		t.Fatalf("replay changed state:\nbefore %+v\nafter  %+v", before, after)
	}

	// The next index still applies normally.
	res, applied, err := store.ApplyOperationOnce(6, Operation{
		Kind:  OpAcquireLease,
		Lease: &LeaseOperation{RunID: "run-1", Owner: "worker-2", Duration: 30 * time.Second},
	}, at.Add(time.Minute))
	if err != nil || !applied {
		t.Fatalf("op 6: applied=%v err=%v", applied, err)
	}
	if res.Token != 2 {
		t.Fatalf("op 6 token = %d, want 2", res.Token)
	}
}
