// Package raftjournal replicates the Relay step journal through
// Raft, per DESIGN.md: journal appends and run ownership are Raft
// log command types applied by the FSM on every replica, so the
// journal itself is the replicated state. One append is one Raft
// log entry and one BoltDB transaction on apply; there is no
// batching in v1.
//
// A Node exposes the same operations as journal.Store, so the gRPC
// coordinator can sit on either the single-node store or a Raft
// node without changing. Writes and reads for replay go to the
// leader only: a follower rejects them with *journal.NotLeaderError
// carrying the leader hint, because resume acting on a stale
// journal is how a tool gets executed twice. There is no write
// forwarding in v1; the caller follows the hint or retries against
// its node list.
//
// Every log command carries the proposer's timestamp, and the FSM
// applies it with the journal store's explicit-time methods, so
// replicas stamp records and lease expiries identically. The FSM
// snapshot is a consistent copy of the journal BoltDB file, which
// is what lets a lagging replica catch up after log compaction
// instead of replaying the full log.
package raftjournal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// applyTimeout bounds how long a write waits for its command to
// commit on a majority.
const applyTimeout = 10 * time.Second

// Server is one cluster member: a Raft server ID and the address
// its transport listens on.
type Server struct {
	ID      string
	Address string
}

// Config configures one Raft journal node.
type Config struct {
	// ID is this node's Raft server ID.
	ID string
	// Address is this node's Raft listen/advertise address. It must
	// match the peer list entry for ID.
	Address string
	// DataDir holds the Raft log, stable store, snapshots, and the
	// journal database. Required: a journal node that loses its
	// disk on restart cannot prove what it committed.
	DataDir string
	// Peers lists every cluster member, including this node. A fresh
	// node bootstraps with this configuration; a node restarting on
	// an existing DataDir resumes from disk and does not bootstrap
	// again. Every member is started with the same peer list, the
	// same static shape go-job-queue's Compose cluster uses.
	Peers []Server
	// Transport carries Raft RPCs. Nil selects a TCP transport bound
	// to Address; tests may pass an in-memory transport instead, in
	// which case Address must be that transport's address.
	Transport raft.Transport
	// SnapshotThreshold and TrailingLogs override the Raft defaults
	// when positive. Tests lower them to force snapshot catch-up.
	SnapshotThreshold uint64
	TrailingLogs      uint64
	// SnapshotInterval overrides how often Raft checks whether the
	// log needs a snapshot, when positive. Tests lower it.
	SnapshotInterval time.Duration
	// LogOutput receives Raft's own log lines. Nil discards them;
	// the coordinator passes os.Stderr.
	LogOutput io.Writer
}

// Node is one Raft-replicated journal node.
type Node struct {
	id        string
	address   string
	raft      *raft.Raft
	store     *journal.Store
	raftStore io.Closer
	transport raft.Transport
}

// New opens the journal under cfg.DataDir and starts Raft over it.
func New(cfg Config) (*Node, error) {
	if cfg.ID == "" {
		return nil, errors.New("raftjournal: node ID must not be empty")
	}
	if cfg.Address == "" {
		return nil, errors.New("raftjournal: address must not be empty")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("raftjournal: data directory must not be empty")
	}
	if len(cfg.Peers) == 0 {
		return nil, errors.New("raftjournal: peer list must not be empty")
	}
	servers := make([]raft.Server, 0, len(cfg.Peers))
	selfFound := false
	for _, p := range cfg.Peers {
		if p.ID == "" || p.Address == "" {
			return nil, errors.New("raftjournal: every peer needs an ID and an address")
		}
		if p.ID == cfg.ID {
			if p.Address != cfg.Address {
				return nil, fmt.Errorf("raftjournal: peer %s has address %s, but node address is %s", p.ID, p.Address, cfg.Address)
			}
			selfFound = true
		}
		servers = append(servers, raft.Server{
			ID:      raft.ServerID(p.ID),
			Address: raft.ServerAddress(p.Address),
		})
	}
	if !selfFound {
		return nil, fmt.Errorf("raftjournal: peer list does not include this node (%s)", cfg.ID)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("raftjournal: create data directory: %w", err)
	}
	store, err := journal.Open(filepath.Join(cfg.DataDir, "journal.db"))
	if err != nil {
		return nil, fmt.Errorf("raftjournal: open journal: %w", err)
	}
	raftStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("raftjournal: open raft store: %w", err)
	}
	logOutput := cfg.LogOutput
	if logOutput == nil {
		logOutput = io.Discard
	}
	snapshots, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, logOutput)
	if err != nil {
		raftStore.Close()
		store.Close()
		return nil, fmt.Errorf("raftjournal: create snapshot store: %w", err)
	}
	transport := cfg.Transport
	if transport == nil {
		t, err := raft.NewTCPTransport(cfg.Address, nil, 3, 10*time.Second, logOutput)
		if err != nil {
			raftStore.Close()
			store.Close()
			return nil, fmt.Errorf("raftjournal: create transport: %w", err)
		}
		transport = t
	}

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.ID)
	raftCfg.LogOutput = logOutput
	if cfg.SnapshotThreshold > 0 {
		raftCfg.SnapshotThreshold = cfg.SnapshotThreshold
	}
	if cfg.TrailingLogs > 0 {
		raftCfg.TrailingLogs = cfg.TrailingLogs
	}
	if cfg.SnapshotInterval > 0 {
		raftCfg.SnapshotInterval = cfg.SnapshotInterval
	}

	r, err := raft.NewRaft(raftCfg, &fsm{store: store}, raftStore, raftStore, snapshots, transport)
	if err != nil {
		raftStore.Close()
		store.Close()
		return nil, fmt.Errorf("raftjournal: start raft: %w", err)
	}

	hasState, err := raft.HasExistingState(raftStore, raftStore, snapshots)
	if err != nil {
		r.Shutdown()
		raftStore.Close()
		store.Close()
		return nil, fmt.Errorf("raftjournal: check existing state: %w", err)
	}
	if !hasState {
		if err := r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil {
			r.Shutdown()
			raftStore.Close()
			store.Close()
			return nil, fmt.Errorf("raftjournal: bootstrap: %w", err)
		}
	}

	return &Node{
		id:        cfg.ID,
		address:   cfg.Address,
		raft:      r,
		store:     store,
		raftStore: raftStore,
		transport: transport,
	}, nil
}

// ID returns this node's Raft server ID.
func (n *Node) ID() string { return n.id }

// Address returns this node's Raft address.
func (n *Node) Address() string { return n.address }

// IsLeader reports whether this node is the current Raft leader.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// Leader returns the current leader's ID and address, or empty
// strings when no leader is known.
func (n *Node) Leader() (id, address string) {
	addr := n.raft.Leader()
	if addr == "" {
		return "", ""
	}
	future := n.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return "", string(addr)
	}
	for _, s := range future.Configuration().Servers {
		if s.Address == addr {
			return string(s.ID), string(s.Address)
		}
	}
	return "", string(addr)
}

// AppliedIndex is the last Raft log index this node has applied to
// its journal. Tests and the recovery bench use it to watch a
// restarted follower catch up.
func (n *Node) AppliedIndex() uint64 { return n.raft.AppliedIndex() }

// WaitForLeader blocks until this node knows a leader (itself or a
// peer) or the timeout passes.
func (n *Node) WaitForLeader(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if addr := n.raft.Leader(); addr != "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("raftjournal: no leader known after %s", timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Shutdown stops Raft and closes the journal and Raft stores, so
// the node can restart on the same data directory. Tests use it as
// the leader/follower kill: the process stops answering RPCs and
// its disk state is whatever it had committed.
func (n *Node) Shutdown() error {
	if err := n.raft.Shutdown().Error(); err != nil {
		return err
	}
	if closer, ok := n.transport.(io.Closer); ok {
		_ = closer.Close()
	}
	if err := n.raftStore.Close(); err != nil {
		return err
	}
	return n.store.Close()
}

func (n *Node) notLeader() error {
	id, addr := n.Leader()
	return &journal.NotLeaderError{LeaderID: id, LeaderAddress: addr}
}

// command is one Raft log entry: a journal Operation plus the
// proposer's timestamp. The FSM applies the operation at At on
// every replica, exactly once per log index (see
// journal.Store.ApplyOperationOnce), so restart replay of the log
// cannot re-grant a lease or duplicate a record.
type command struct {
	At time.Time         `json:"at"`
	Op journal.Operation `json:"op"`
}

// applyResult is what the FSM returns for one command. Err is the
// journal error the apply produced, identical on every replica
// because the apply is deterministic.
type applyResult struct {
	Result journal.OperationResult
	Err    error
}

// propose replicates one command through the Raft log and returns
// the FSM's result once a majority has committed it. Only the
// leader proposes; followers return *journal.NotLeaderError.
func (n *Node) propose(op journal.Operation) (applyResult, error) {
	if !n.IsLeader() {
		return applyResult{}, n.notLeader()
	}
	data, err := json.Marshal(command{At: time.Now().UTC(), Op: op})
	if err != nil {
		return applyResult{}, fmt.Errorf("raftjournal: encode %s command: %w", op.Kind, err)
	}
	future := n.raft.Apply(data, applyTimeout)
	if err := future.Error(); err != nil {
		// Leadership was lost or the entry did not commit in time.
		// The command may still commit later; journal deduplication
		// makes an identical retry safe.
		return applyResult{}, fmt.Errorf("raftjournal: replicate %s: %w", op.Kind, err)
	}
	res, ok := future.Response().(applyResult)
	if !ok {
		return applyResult{}, fmt.Errorf("raftjournal: unexpected FSM response %T", future.Response())
	}
	return res, res.Err
}

// StartRun replicates a RUN_STARTED append. A repeated start
// idempotency key returns the stored record with Deduplicated set,
// exactly as the single-node store does.
func (n *Node) StartRun(req journal.StartRunRequest) (journal.AppendResult, error) {
	res, err := n.propose(journal.Operation{Kind: journal.OpStartRun, StartRun: &req})
	return res.Result.Append, err
}

// Append replicates one journal record append and returns the
// record the FSM actually stored, including on a deduplicated
// retry. The acknowledgement means a Raft majority holds the
// record, which is what makes journal-before-execute safe across a
// leader kill.
func (n *Node) Append(rec journal.Record) (journal.AppendResult, error) {
	res, err := n.propose(journal.Operation{Kind: journal.OpAppend, Record: &rec})
	return res.Result.Append, err
}

// AcquireLease replicates a run lease grant and returns the fencing
// token. Lease state is replicated, so a new leader fences the old
// owner exactly as the old leader would have.
func (n *Node) AcquireLease(runID, owner string, duration time.Duration) (int64, time.Time, error) {
	res, err := n.propose(journal.Operation{Kind: journal.OpAcquireLease, Lease: &journal.LeaseOperation{
		RunID: runID, Owner: owner, Duration: duration,
	}})
	return res.Result.Token, res.Result.ExpiresAt, err
}

// RenewLease replicates a lease renewal.
func (n *Node) RenewLease(runID, owner string, token int64, duration time.Duration) (time.Time, error) {
	res, err := n.propose(journal.Operation{Kind: journal.OpRenewLease, Lease: &journal.LeaseOperation{
		RunID: runID, Owner: owner, Token: token, Duration: duration,
	}})
	return res.Result.ExpiresAt, err
}

// ReleaseLease replicates a lease release.
func (n *Node) ReleaseLease(runID, owner string, token int64) error {
	_, err := n.propose(journal.Operation{Kind: journal.OpReleaseLease, Lease: &journal.LeaseOperation{
		RunID: runID, Owner: owner, Token: token,
	}})
	return err
}

// verifyLeader confirms this node is still the leader with a quorum
// heartbeat round before a replay read, so the read cannot serve a
// journal that a newer leader has already moved past. The barrier
// then waits until the FSM has applied every entry committed
// before it, including entries from a previous leader's term that
// this leader holds in its log but has not applied yet. Without
// the barrier, a freshly elected leader could answer a resume read
// from a journal missing the last committed intent. The cost is
// one barrier entry per read; reads for replay are rare next to
// appends, and correctness wins in v1.
func (n *Node) verifyLeader() error {
	if !n.IsLeader() {
		return n.notLeader()
	}
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return n.notLeader()
	}
	if err := n.raft.Barrier(applyTimeout).Error(); err != nil {
		return n.notLeader()
	}
	return nil
}

// GetRun returns run state from the leader.
func (n *Node) GetRun(runID string) (journal.RunState, error) {
	if err := n.verifyLeader(); err != nil {
		return journal.RunState{}, err
	}
	return n.store.GetRun(runID)
}

// GetJournal returns one page of a run's journal from the leader,
// for replay.
func (n *Node) GetJournal(runID string, afterSeq int64, limit int) ([]journal.Record, bool, error) {
	if err := n.verifyLeader(); err != nil {
		return nil, false, err
	}
	return n.store.GetJournal(runID, afterSeq, limit)
}

// LookupIdempotencyKey resolves a key on the leader.
func (n *Node) LookupIdempotencyKey(key string) (journal.Record, bool, error) {
	if err := n.verifyLeader(); err != nil {
		return journal.Record{}, false, err
	}
	return n.store.LookupIdempotencyKey(key)
}

// StepState returns one step's reconciliation state from the leader.
func (n *Node) StepState(runID, stepID string) (journal.StepState, error) {
	if err := n.verifyLeader(); err != nil {
		return journal.StepState{}, err
	}
	return n.store.StepState(runID, stepID)
}

// PendingIntents returns the run's unreconciled intents from the
// leader: exactly what resume must reconcile before executing.
func (n *Node) PendingIntents(runID string) ([]journal.StepState, error) {
	if err := n.verifyLeader(); err != nil {
		return nil, err
	}
	return n.store.PendingIntents(runID)
}

// LocalGetRun reads this node's own journal without a leader check.
// The result may be stale. It exists for tests, the recovery bench,
// and operator diagnostics (watching a follower catch up) and must
// never drive replay or a side effect.
func (n *Node) LocalGetRun(runID string) (journal.RunState, error) {
	return n.store.GetRun(runID)
}

// LocalGetJournal is LocalGetRun for journal records: possibly
// stale, diagnostics only.
func (n *Node) LocalGetJournal(runID string, afterSeq int64, limit int) ([]journal.Record, bool, error) {
	return n.store.GetJournal(runID, afterSeq, limit)
}

// fsm applies committed journal commands to the local store.
type fsm struct {
	store *journal.Store
}

func (f *fsm) Apply(l *raft.Log) interface{} {
	var cmd command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return applyResult{Err: fmt.Errorf("raftjournal: decode log command: %w", err)}
	}
	res, _, err := f.store.ApplyOperationOnce(l.Index, cmd.Op, cmd.At)
	return applyResult{Result: res, Err: err}
}

// Snapshot returns a consistent copy of the journal database. This
// is the real FSM snapshot DESIGN.md requires before any claim
// about a lagging node catching up or the log being compacted.
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	// Capture the bytes now, at the snapshot index. Persist runs
	// later and applies may have moved the journal on by then; a
	// snapshot that silently includes later entries would replay
	// lease grants on restore and fence the current owner. Holding
	// the copy in memory is the v1 tradeoff; the journal is capped
	// per record and runs are short.
	var buf bytes.Buffer
	if err := f.store.Snapshot(&buf); err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: buf.Bytes()}, nil
}

// Restore replaces the journal with a snapshot from the leader.
func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return f.store.Restore(rc)
}

type fsmSnapshot struct {
	data []byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
