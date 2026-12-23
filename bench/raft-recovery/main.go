// Command raft-recovery measures Relay leader-kill recovery on a
// 3-node Raft journal cluster and writes raw per-run JSON.
//
// Each run: start a run on the leader, journal a tool intent,
// apply the mock email effect under its idempotency key, then kill
// the leader before TOOL_OUTCOME commits. Resume against the new
// leader reconciles by idempotency key and appends the outcome.
// Recovery time follows DESIGN.md: from issuing the kill to the
// first journal append the new leader commits and acknowledges
// (here, the reconciled outcome). Leader election time is reported
// separately. The killed node then restarts and must catch up to
// the full journal before the next run.
//
// Honest limits: nodes are goroutines in this process over TCP
// localhost, and kill is a Raft shutdown, not SIGKILL of a
// coordinator process. The headline 1,000-run chaos benchmark over
// Docker Compose is a later milestone; this bench proves the
// recovery path and gives a first distribution. Recorded/mock
// effects only: provider spend is $0.
//
// Usage:
//
//	go run ./bench/raft-recovery -runs 20 -out bench/results-raft-recovery.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/raftjournal"
)

type runResult struct {
	Run              int     `json:"run"`
	RunID            string  `json:"run_id"`
	KilledLeader     string  `json:"killed_leader"`
	NewLeader        string  `json:"new_leader"`
	ElectionMs       float64 `json:"election_ms"`
	RecoveryMs       float64 `json:"recovery_ms"`
	CatchUpMs        float64 `json:"restarted_node_catchup_ms"`
	EffectAttempts   int     `json:"effect_attempts"`
	Effects          int     `json:"effects"`
	DuplicateEffects int     `json:"duplicate_effects"`
	Completed        bool    `json:"completed"`
}

type summary struct {
	Runs             int     `json:"runs"`
	DuplicateEffects int     `json:"duplicate_effects"`
	CompletionRate   float64 `json:"completion_rate"`
	RecoveryP50Ms    float64 `json:"recovery_p50_ms"`
	RecoveryP99Ms    float64 `json:"recovery_p99_ms"`
	ElectionP50Ms    float64 `json:"election_p50_ms"`
	ElectionP99Ms    float64 `json:"election_p99_ms"`
}

type report struct {
	Benchmark    string      `json:"benchmark"`
	GeneratedAt  string      `json:"generated_at"`
	GitSHA       string      `json:"git_sha"`
	GoVersion    string      `json:"go_version"`
	Machine      string      `json:"machine"`
	ClusterNodes int         `json:"cluster_nodes"`
	Transport    string      `json:"transport"`
	KillMethod   string      `json:"kill_method"`
	RecoveryDef  string      `json:"recovery_definition"`
	ProviderCost string      `json:"provider_cost"`
	Runs         []runResult `json:"runs"`
	Summary      summary     `json:"summary"`
}

// mockEmail counts accepted effects per idempotency key and
// supports lookup by key: the supported exactly-once case.
type mockEmail struct {
	mu       sync.Mutex
	effects  map[string]int
	attempts map[string]int
}

func (m *mockEmail) send(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts[key]++
	if m.effects[key] == 0 {
		m.effects[key] = 1
	}
}

func (m *mockEmail) lookup(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.effects[key] > 0
}

type cluster struct {
	nodes   []*raftjournal.Node
	configs []raftjournal.Config
	alive   []bool
}

func freeAddr() (string, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := lis.Addr().String()
	lis.Close()
	return addr, nil
}

func newCluster(base string) (*cluster, error) {
	const count = 3
	peers := make([]raftjournal.Server, count)
	for i := range peers {
		addr, err := freeAddr()
		if err != nil {
			return nil, err
		}
		peers[i] = raftjournal.Server{ID: fmt.Sprintf("node%d", i+1), Address: addr}
	}
	c := &cluster{alive: make([]bool, count)}
	for i := range peers {
		cfg := raftjournal.Config{
			ID:      peers[i].ID,
			Address: peers[i].Address,
			DataDir: filepath.Join(base, peers[i].ID),
			Peers:   peers,
		}
		node, err := raftjournal.New(cfg)
		if err != nil {
			c.shutdown()
			return nil, err
		}
		c.nodes = append(c.nodes, node)
		c.configs = append(c.configs, cfg)
		c.alive[i] = true
	}
	return c, nil
}

func (c *cluster) shutdown() {
	for i, n := range c.nodes {
		if c.alive[i] {
			n.Shutdown()
			c.alive[i] = false
		}
	}
}

func (c *cluster) leader(timeout time.Duration) (int, *raftjournal.Node, error) {
	deadline := time.Now().Add(timeout)
	for {
		for i, n := range c.nodes {
			if c.alive[i] && n.IsLeader() {
				return i, n, nil
			}
		}
		if time.Now().After(deadline) {
			return -1, nil, fmt.Errorf("no leader elected within %s", timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cluster) waitJournalLen(i int, runID string, want int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		records, _, err := c.nodes[i].LocalGetJournal(runID, -1, 0)
		if err == nil && len(records) == want {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s journal for %s did not reach %d records within %s (err %v)",
				c.configs[i].ID, runID, want, timeout, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

// nearestRank is the percentile definition DESIGN.md specifies.
func nearestRank(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func runBench(runs int) (*report, error) {
	base, err := os.MkdirTemp("", "relay-raft-recovery-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(base)

	c, err := newCluster(base)
	if err != nil {
		return nil, err
	}
	defer c.shutdown()

	email := &mockEmail{effects: map[string]int{}, attempts: map[string]int{}}
	rep := &report{
		Benchmark:    "raft leader-kill recovery",
		GeneratedAt:  time.Now().UTC().Format(time.RFC3339),
		GoVersion:    runtime.Version(),
		Machine:      runtime.GOOS + "/" + runtime.GOARCH,
		ClusterNodes: 3,
		Transport:    "TCP localhost, in-process nodes",
		KillMethod:   "Raft shutdown of the leader node (not SIGKILL)",
		RecoveryDef:  "kill issued to first journal append committed and acknowledged by the new leader (reconciled TOOL_OUTCOME)",
		ProviderCost: "$0 (mock effect, no live provider)",
	}

	for run := 0; run < runs; run++ {
		runID := fmt.Sprintf("bench-run-%d", run)
		leaderIdx, leader, err := c.leader(20 * time.Second)
		if err != nil {
			return nil, err
		}
		if _, err := leader.StartRun(journal.StartRunRequest{
			RunID:               runID,
			StartIdempotencyKey: "start-" + runID,
			AgentName:           "bench-agent",
			CodeVersion:         "bench",
			Input:               json.RawMessage(`{"topic":"raft"}`),
		}); err != nil {
			return nil, fmt.Errorf("run %d StartRun: %w", run, err)
		}
		token, _, err := leader.AcquireLease(runID, "worker-1", 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("run %d AcquireLease: %w", run, err)
		}
		key := journal.DeriveIdempotencyKey(runID, "0/tool/0", "send_email", 0)
		hash, err := journal.HashInput(json.RawMessage(`{"to":"a@example.com"}`))
		if err != nil {
			return nil, err
		}
		if _, err := leader.Append(journal.Record{
			RunID: runID, StepID: "0", Kind: journal.KindToolIntent, Name: "send_email",
			InputHash: hash, IdempotencyKey: key, FencingToken: token,
			Payload: json.RawMessage(`{"tool_name":"send_email","effect_epoch":0,"arguments":{"to":"a@example.com"}}`),
		}); err != nil {
			return nil, fmt.Errorf("run %d Append intent: %w", run, err)
		}
		email.send(key)

		killAt := time.Now()
		if err := c.nodes[leaderIdx].Shutdown(); err != nil {
			return nil, fmt.Errorf("run %d kill leader: %w", run, err)
		}
		c.alive[leaderIdx] = false

		_, newLeader, err := c.leader(20 * time.Second)
		if err != nil {
			return nil, fmt.Errorf("run %d: %w", run, err)
		}
		election := time.Since(killAt)

		pending, err := newLeader.PendingIntents(runID)
		if err != nil {
			return nil, fmt.Errorf("run %d PendingIntents: %w", run, err)
		}
		if len(pending) != 1 {
			return nil, fmt.Errorf("run %d: %d pending intents on new leader, want 1", run, len(pending))
		}
		newToken, _, err := newLeader.AcquireLease(runID, "worker-1", 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("run %d re-acquire lease: %w", run, err)
		}
		if !email.lookup(key) {
			return nil, fmt.Errorf("run %d: lookup by idempotency key missed the effect", run)
		}
		if _, err := newLeader.Append(journal.Record{
			RunID: runID, StepID: "0", Kind: journal.KindToolOutcome, Name: "send_email",
			IdempotencyKey: key, FencingToken: newToken,
			Payload: json.RawMessage(`{"status":"succeeded","result":{"id":"msg-1"},"reconciled":true}`),
		}); err != nil {
			return nil, fmt.Errorf("run %d Append outcome: %w", run, err)
		}
		recovery := time.Since(killAt)
		if _, err := newLeader.Append(journal.Record{
			RunID: runID, Kind: journal.KindRunCompleted, FencingToken: newToken,
			Payload: json.RawMessage(`{"output":{"sent":true}}`),
		}); err != nil {
			return nil, fmt.Errorf("run %d Append RUN_COMPLETED: %w", run, err)
		}

		// Restart the killed node; it must catch up to the full
		// journal before the next run kills a leader again.
		catchUpAt := time.Now()
		node, err := raftjournal.New(c.configs[leaderIdx])
		if err != nil {
			return nil, fmt.Errorf("run %d restart killed node: %w", run, err)
		}
		c.nodes[leaderIdx] = node
		c.alive[leaderIdx] = true
		if err := c.waitJournalLen(leaderIdx, runID, 4, 20*time.Second); err != nil {
			return nil, fmt.Errorf("run %d: %w", run, err)
		}
		catchUp := time.Since(catchUpAt)

		effects := email.effects[key]
		dup := effects - 1
		if dup < 0 {
			dup = 0
		}
		rep.Runs = append(rep.Runs, runResult{
			Run:              run,
			RunID:            runID,
			KilledLeader:     c.configs[leaderIdx].ID,
			NewLeader:        newLeader.ID(),
			ElectionMs:       ms(election),
			RecoveryMs:       ms(recovery),
			CatchUpMs:        ms(catchUp),
			EffectAttempts:   email.attempts[key],
			Effects:          effects,
			DuplicateEffects: dup,
			Completed:        true,
		})
		fmt.Printf("run %d: killed %s, new leader %s, election %.1f ms, recovery %.1f ms, catch-up %.1f ms, effects %d\n",
			run, c.configs[leaderIdx].ID, newLeader.ID(), ms(election), ms(recovery), ms(catchUp), effects)
	}

	var recoveries, elections []float64
	completed := 0
	for _, r := range rep.Runs {
		recoveries = append(recoveries, r.RecoveryMs)
		elections = append(elections, r.ElectionMs)
		rep.Summary.DuplicateEffects += r.DuplicateEffects
		if r.Completed {
			completed++
		}
	}
	sort.Float64s(recoveries)
	sort.Float64s(elections)
	rep.Summary.Runs = runs
	if runs > 0 {
		rep.Summary.CompletionRate = float64(completed) / float64(runs)
	}
	rep.Summary.RecoveryP50Ms = nearestRank(recoveries, 50)
	rep.Summary.RecoveryP99Ms = nearestRank(recoveries, 99)
	rep.Summary.ElectionP50Ms = nearestRank(elections, 50)
	rep.Summary.ElectionP99Ms = nearestRank(elections, 99)
	return rep, nil
}

func main() {
	runs := flag.Int("runs", 20, "leader-kill runs")
	out := flag.String("out", "", "write raw JSON results to this path")
	gitSHA := flag.String("git-sha", "unknown", "git SHA recorded in the results")
	flag.Parse()

	rep, err := runBench(*runs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "raft-recovery: %v\n", err)
		os.Exit(1)
	}
	rep.GitSHA = *gitSHA
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "raft-recovery: encode results: %v\n", err)
		os.Exit(1)
	}
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "raft-recovery: write %s: %v\n", *out, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %s\n", *out)
	}
	fmt.Printf("summary: %d runs, duplicate effects %d, completion %.0f%%, recovery p50 %.1f ms p99 %.1f ms, election p50 %.1f ms p99 %.1f ms\n",
		rep.Summary.Runs, rep.Summary.DuplicateEffects, rep.Summary.CompletionRate*100,
		rep.Summary.RecoveryP50Ms, rep.Summary.RecoveryP99Ms,
		rep.Summary.ElectionP50Ms, rep.Summary.ElectionP99Ms)
	if rep.Summary.DuplicateEffects > 0 || rep.Summary.CompletionRate < 1 {
		fmt.Fprintln(os.Stderr, "raft-recovery: gated target missed (duplicate effects or incomplete runs)")
		os.Exit(1)
	}
}
