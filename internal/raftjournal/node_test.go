package raftjournal

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// testCluster is a 3-node Raft journal cluster over real TCP
// transports with on-disk data directories, so kill and restart
// exercise the same persistence a coordinator process restart does.
// Kill is Shutdown: the node stops answering RPCs and its disk
// holds whatever it had committed. It is not SIGKILL; the process
// boundary is covered by the Python SDK kill test against the
// single-node coordinator, and the headline chaos benchmark will
// SIGKILL coordinator processes.
type testCluster struct {
	nodes   []*Node
	configs []Config
	alive   []bool
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := lis.Addr().String()
	lis.Close()
	return addr
}

func newTestCluster(t *testing.T, tweak func(*Config)) *testCluster {
	t.Helper()
	const count = 3
	peers := make([]Server, count)
	for i := range peers {
		peers[i] = Server{ID: fmt.Sprintf("node%d", i+1), Address: freeAddr(t)}
	}
	c := &testCluster{alive: make([]bool, count)}
	base := t.TempDir()
	for i := range peers {
		cfg := Config{
			ID:      peers[i].ID,
			Address: peers[i].Address,
			DataDir: filepath.Join(base, peers[i].ID),
			Peers:   peers,
		}
		if tweak != nil {
			tweak(&cfg)
		}
		node, err := New(cfg)
		if err != nil {
			t.Fatalf("New %s: %v", cfg.ID, err)
		}
		c.nodes = append(c.nodes, node)
		c.configs = append(c.configs, cfg)
		c.alive[i] = true
	}
	t.Cleanup(func() {
		for i, n := range c.nodes {
			if c.alive[i] {
				n.Shutdown()
			}
		}
	})
	return c
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// leader returns the index and node of the current leader among
// live nodes, waiting for an election if needed.
func (c *testCluster) leader(t *testing.T) (int, *Node) {
	t.Helper()
	idx := -1
	var leader *Node
	waitFor(t, 20*time.Second, "a leader to be elected", func() bool {
		for i, n := range c.nodes {
			if c.alive[i] && n.IsLeader() {
				idx, leader = i, n
				return true
			}
		}
		return false
	})
	return idx, leader
}

func (c *testCluster) kill(t *testing.T, i int) {
	t.Helper()
	if err := c.nodes[i].Shutdown(); err != nil {
		t.Fatalf("kill %s: %v", c.configs[i].ID, err)
	}
	c.alive[i] = false
}

func (c *testCluster) restart(t *testing.T, i int) {
	t.Helper()
	node, err := New(c.configs[i])
	if err != nil {
		t.Fatalf("restart %s: %v", c.configs[i].ID, err)
	}
	c.nodes[i] = node
	c.alive[i] = true
}

// waitJournalLen waits until node i's local journal for runID holds
// want records, then returns them.
func (c *testCluster) waitJournalLen(t *testing.T, i int, runID string, want int) []journal.Record {
	t.Helper()
	var records []journal.Record
	defer func() {
		if t.Failed() {
			state, err := c.nodes[i].LocalGetRun(runID)
			leaderID, leaderAddr := c.nodes[i].Leader()
			t.Logf("diagnostic %s: local run state %+v err %v, applied %d, isLeader %v, leader %s %s",
				c.configs[i].ID, state, err, c.nodes[i].AppliedIndex(), c.nodes[i].IsLeader(), leaderID, leaderAddr)
		}
	}()
	waitFor(t, 20*time.Second, fmt.Sprintf("%s journal to reach %d records", c.configs[i].ID, want), func() bool {
		recs, _, err := c.nodes[i].LocalGetJournal(runID, -1, 0)
		if err != nil {
			return false
		}
		records = recs
		return len(recs) == want
	})
	return records
}

func startRun(t *testing.T, leader *Node, runID string) int64 {
	t.Helper()
	if _, err := leader.StartRun(journal.StartRunRequest{
		RunID:               runID,
		StartIdempotencyKey: "start-" + runID,
		AgentName:           "research-agent",
		CodeVersion:         "test",
		Input:               json.RawMessage(`{"topic":"raft"}`),
	}); err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	token, _, err := leader.AcquireLease(runID, "worker-1", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	return token
}

func toolIntent(runID, stepID, key string, token int64) journal.Record {
	hash, _ := journal.HashInput(json.RawMessage(`{"to":"a@example.com"}`))
	return journal.Record{
		RunID:          runID,
		StepID:         stepID,
		Kind:           journal.KindToolIntent,
		Name:           "send_email",
		InputHash:      hash,
		IdempotencyKey: key,
		FencingToken:   token,
		Payload:        json.RawMessage(`{"tool_name":"send_email","effect_epoch":0,"arguments":{"to":"a@example.com"}}`),
	}
}

func toolOutcome(runID, stepID, key string, token int64) journal.Record {
	return journal.Record{
		RunID:          runID,
		StepID:         stepID,
		Kind:           journal.KindToolOutcome,
		Name:           "send_email",
		IdempotencyKey: key,
		FencingToken:   token,
		Payload:        json.RawMessage(`{"status":"succeeded","result":{"id":"msg-1"},"reconciled":true}`),
	}
}

func TestJournalReplicatesToFollowers(t *testing.T) {
	c := newTestCluster(t, nil)
	leaderIdx, leader := c.leader(t)

	token := startRun(t, leader, "run-1")
	key := journal.DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	intent, err := leader.Append(toolIntent("run-1", "0", key, token))
	if err != nil {
		t.Fatalf("Append intent: %v", err)
	}
	if _, err := leader.Append(toolOutcome("run-1", "0", key, token)); err != nil {
		t.Fatalf("Append outcome: %v", err)
	}

	// A duplicate intent retry returns the stored record, not a new
	// one: the fix for the queue's unstored-ID defect, now through
	// the Raft log.
	dup, err := leader.Append(toolIntent("run-1", "0", key, token))
	if err != nil {
		t.Fatalf("Append duplicate intent: %v", err)
	}
	if !dup.Deduplicated || dup.Record.Seq != intent.Record.Seq {
		t.Fatalf("duplicate intent = %+v, want deduplicated seq %d", dup, intent.Record.Seq)
	}

	// Every replica converges to byte-identical records.
	var want []journal.Record
	for i := range c.nodes {
		records := c.waitJournalLen(t, i, "run-1", 3)
		if want == nil {
			want = records
		} else if !reflect.DeepEqual(records, want) {
			t.Fatalf("%s journal diverges:\n got %+v\nwant %+v", c.configs[i].ID, records, want)
		}
	}

	// Followers reject writes and replay reads with a leader hint.
	for i, n := range c.nodes {
		if i == leaderIdx {
			continue
		}
		_, err := n.Append(toolIntent("run-1", "1", "key-1", token))
		var notLeader *journal.NotLeaderError
		if !errors.As(err, &notLeader) {
			t.Fatalf("follower Append err = %v, want NotLeaderError", err)
		}
		if notLeader.LeaderID != leader.ID() {
			t.Fatalf("leader hint = %q, want %q", notLeader.LeaderID, leader.ID())
		}
		if _, _, err := n.GetJournal("run-1", -1, 0); !errors.Is(err, journal.ErrNotLeader) {
			t.Fatalf("follower GetJournal err = %v, want ErrNotLeader", err)
		}
	}
}

// mockEmail is the supported exactly-once case from DESIGN.md: it
// accepts an idempotency key, counts accepted effects per key, and
// supports authoritative lookup by key.
type mockEmail struct {
	mu       sync.Mutex
	effects  map[string]int
	attempts int
}

func (m *mockEmail) send(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts++
	if m.effects[key] == 0 {
		m.effects[key] = 1
	}
}

func (m *mockEmail) lookup(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.effects[key] > 0
}

// TestLeaderKillResumeExactlyOnce is the Week 3 chaos slice: the
// leader dies after the tool effect and before TOOL_OUTCOME commits.
// Resume against the new leader reconciles by idempotency key and
// completes the run with exactly one effect.
func TestLeaderKillResumeExactlyOnce(t *testing.T) {
	c := newTestCluster(t, nil)
	leaderIdx, leader := c.leader(t)
	email := &mockEmail{effects: map[string]int{}}

	token := startRun(t, leader, "run-1")
	key := journal.DeriveIdempotencyKey("run-1", "0/tool/0", "send_email", 0)
	if _, err := leader.Append(toolIntent("run-1", "0", key, token)); err != nil {
		t.Fatalf("Append intent: %v", err)
	}
	// Intent is committed on a majority; now the effect happens and
	// the leader dies before the outcome is journaled.
	email.send(key)
	killAt := time.Now()
	c.kill(t, leaderIdx)

	_, newLeader := c.leader(t)
	if newLeader == leader {
		t.Fatal("killed leader is still leader")
	}

	// Resume: the new leader's journal shows the pending intent, so
	// the runner reconciles instead of re-executing.
	pending, err := newLeader.PendingIntents("run-1")
	if err != nil {
		t.Fatalf("PendingIntents on new leader: %v", err)
	}
	if len(pending) != 1 || pending[0].StepID != "0" || pending[0].Intent.IdempotencyKey != key {
		t.Fatalf("pending intents = %+v, want the send_email intent", pending)
	}
	// Same owner re-acquires, fencing the crashed incarnation.
	newToken, _, err := newLeader.AcquireLease("run-1", "worker-1", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquireLease on new leader: %v", err)
	}
	if newToken <= token {
		t.Fatalf("fencing token did not advance: %d -> %d", token, newToken)
	}
	if _, err := newLeader.Append(toolOutcome("run-1", "0", key, token)); !errors.Is(err, journal.ErrStaleFencingToken) {
		t.Fatalf("append with old token err = %v, want ErrStaleFencingToken", err)
	}
	if !email.lookup(key) {
		t.Fatal("lookup by idempotency key did not find the effect")
	}
	if _, err := newLeader.Append(toolOutcome("run-1", "0", key, newToken)); err != nil {
		t.Fatalf("Append reconciled outcome: %v", err)
	}
	recovery := time.Since(killAt)
	if _, err := newLeader.Append(journal.Record{
		RunID:        "run-1",
		Kind:         journal.KindRunCompleted,
		FencingToken: newToken,
		Payload:      json.RawMessage(`{"output":{"sent":true}}`),
	}); err != nil {
		t.Fatalf("Append RUN_COMPLETED: %v", err)
	}

	if email.attempts != 1 || email.effects[key] != 1 {
		t.Fatalf("email attempts=%d effects=%d, want exactly 1 of each", email.attempts, email.effects[key])
	}
	t.Logf("leader kill to reconciled outcome committed: %s tokens %d -> %d", recovery, token, newToken)

	// The killed leader restarts on its disk and catches up to the
	// full journal, identical to the new leader's.
	c.restart(t, leaderIdx)
	records := c.waitJournalLen(t, leaderIdx, "run-1", 4)
	leaderRecords, _, err := newLeader.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatalf("GetJournal on new leader: %v", err)
	}
	if !reflect.DeepEqual(records, leaderRecords) {
		t.Fatalf("restarted node journal diverges:\n got %+v\nwant %+v", records, leaderRecords)
	}
}

func TestFollowerCatchUpAfterRestart(t *testing.T) {
	c := newTestCluster(t, nil)
	leaderIdx, leader := c.leader(t)
	token := startRun(t, leader, "run-1")

	followerIdx := (leaderIdx + 1) % 3
	c.waitJournalLen(t, followerIdx, "run-1", 1)
	c.kill(t, followerIdx)

	const steps = 10
	for i := 0; i < steps; i++ {
		stepID := fmt.Sprintf("%d", i)
		if _, err := leader.Append(journal.Record{
			RunID:        "run-1",
			StepID:       stepID,
			Kind:         journal.KindStepCompleted,
			Name:         "plan",
			FencingToken: token,
			Payload:      json.RawMessage(fmt.Sprintf(`{"output":{"step":%d}}`, i)),
		}); err != nil {
			t.Fatalf("Append step %d: %v", i, err)
		}
	}

	c.restart(t, followerIdx)
	records := c.waitJournalLen(t, followerIdx, "run-1", 1+steps)
	leaderRecords, _, err := leader.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatalf("GetJournal on leader: %v", err)
	}
	if !reflect.DeepEqual(records, leaderRecords) {
		t.Fatalf("caught-up follower journal diverges:\n got %+v\nwant %+v", records, leaderRecords)
	}
}

// TestSnapshotCatchUp forces log compaction on the leader while a
// follower is down, so the follower can only catch up by restoring
// the FSM snapshot. This is the claim DESIGN.md gates on a real
// snapshot.
func TestSnapshotCatchUp(t *testing.T) {
	c := newTestCluster(t, func(cfg *Config) {
		cfg.SnapshotThreshold = 8
		cfg.TrailingLogs = 8
		cfg.SnapshotInterval = 200 * time.Millisecond
	})
	leaderIdx, leader := c.leader(t)
	token := startRun(t, leader, "run-1")

	followerIdx := (leaderIdx + 1) % 3
	c.waitJournalLen(t, followerIdx, "run-1", 1)
	c.kill(t, followerIdx)

	const steps = 40
	for i := 0; i < steps; i++ {
		if _, err := leader.Append(journal.Record{
			RunID:        "run-1",
			StepID:       fmt.Sprintf("%d", i),
			Kind:         journal.KindStepCompleted,
			Name:         "plan",
			FencingToken: token,
			Payload:      json.RawMessage(fmt.Sprintf(`{"output":{"step":%d}}`, i)),
		}); err != nil {
			t.Fatalf("Append step %d: %v", i, err)
		}
	}
	// Give the leader time to snapshot and compact past the point
	// the follower stopped at.
	time.Sleep(2 * time.Second)

	c.restart(t, followerIdx)
	records := c.waitJournalLen(t, followerIdx, "run-1", 1+steps)
	leaderRecords, _, err := leader.GetJournal("run-1", -1, 0)
	if err != nil {
		t.Fatalf("GetJournal on leader: %v", err)
	}
	if !reflect.DeepEqual(records, leaderRecords) {
		t.Fatalf("snapshot-restored follower journal diverges:\n got %+v\nwant %+v", records, leaderRecords)
	}
	// Lease state survives the snapshot too: the fencing token the
	// leader granted is the one the restored node holds.
	state, err := c.nodes[followerIdx].LocalGetRun("run-1")
	if err != nil {
		t.Fatalf("LocalGetRun on restored follower: %v", err)
	}
	if state.FencingToken != token || state.LeaseOwner != "worker-1" {
		t.Fatalf("restored lease = owner %q token %d, want worker-1 token %d",
			state.LeaseOwner, state.FencingToken, token)
	}
}
