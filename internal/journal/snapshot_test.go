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
