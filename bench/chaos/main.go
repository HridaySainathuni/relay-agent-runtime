// Command chaos is Relay's leader-kill chaos benchmark harness: it
// runs the full 20-step demo agent against a 3-node Raft journal
// cluster, kills the Raft leader at a random step, and resumes the
// same run on the new leader.
//
// Per run, from the committed seed: with probability 3/4 the kill
// lands right after a uniformly chosen step's journal record
// commits (steps 0-19); with probability 1/4 it lands in the
// narrow window after the mock email effect and before
// TOOL_OUTCOME commits, which is the window reconciliation exists
// for. The phase counts are reported so coverage of that window is
// visible, not assumed. The agent process stops at the kill point
// (simulated crash), the leader node is shut down, and a fresh
// agent lifetime resumes against the new leader with a fresh
// recorded-LLM counter, so any re-call of a completed LLM step is
// visible in the accounting.
//
// Metrics follow DESIGN.md "Exact metric definitions": duplicate
// side effects counted by the mock outbox per run, completion as
// RUN_COMPLETED reached, recovery from kill issued to the first
// journal append the new leader commits and acknowledges (timed
// in the resume store wrapper), election reported separately, and
// LLM tokens re-spent as recorded tokens of steps re-called after
// their LLM_COMPLETED record had committed. In-flight re-calls
// (intent committed, no completion) are counted separately; the
// kill points here never produce one, and the field says so.
//
// Honest limits: nodes are goroutines in this process over TCP
// localhost, the kill is a Raft shutdown, not SIGKILL of a
// coordinator process under Docker Compose, and the agent stops
// at the kill point instead of surviving it and retrying. This is
// the 200-run stage of the headline set, not the 1,000-run
// benchmark and not a SIGKILL set. Recorded LLM responses and a
// mock email tool keep provider spend at $0, inside the $5 cap.
//
// Usage:
//
//	go run ./bench/chaos -runs 200 -seed 20261224 -out bench/results-chaos-200.json
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/demo"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/raftjournal"
)

const (
	phaseAfterStepCommit  = "after_step_commit"
	phaseAfterEmailEffect = "after_email_effect_before_outcome"
)

type runResult struct {
	Run                int     `json:"run"`
	RunID              string  `json:"run_id"`
	KillStep           int     `json:"kill_step"`
	KillStepName       string  `json:"kill_step_name"`
	Phase              string  `json:"phase"`
	KilledLeader       string  `json:"killed_leader"`
	NewLeader          string  `json:"new_leader"`
	ElectionMs         float64 `json:"election_ms"`
	RecoveryMs         float64 `json:"recovery_ms"`
	CatchUpMs          float64 `json:"restarted_node_catchup_ms"`
	EffectAttempts     int     `json:"effect_attempts"`
	Effects            int     `json:"effects"`
	DuplicateEffects   int     `json:"duplicate_effects"`
	Reconciled         bool    `json:"reconciled_on_resume"`
	LLMCallsBeforeKill int     `json:"llm_calls_before_kill"`
	LLMCallsOnResume   int     `json:"llm_calls_on_resume"`
	TokensRespent      int     `json:"llm_tokens_respent"`
	InflightRecalls    int     `json:"llm_inflight_recalls"`
	InflightTokens     int     `json:"llm_inflight_recall_tokens"`
	Completed          bool    `json:"completed"`
}

type summary struct {
	Runs              int            `json:"runs"`
	DuplicateEffects  int            `json:"duplicate_effects"`
	CompletionRate    float64        `json:"completion_rate"`
	RecoveryP50Ms     float64        `json:"recovery_p50_ms"`
	RecoveryP99Ms     float64        `json:"recovery_p99_ms"`
	ElectionP50Ms     float64        `json:"election_p50_ms"`
	ElectionP99Ms     float64        `json:"election_p99_ms"`
	TokensRespent     int            `json:"llm_tokens_respent"`
	InflightRecalls   int            `json:"llm_inflight_recalls"`
	InflightTokens    int            `json:"llm_inflight_recall_tokens"`
	ReconciledRuns    int            `json:"reconciled_runs"`
	PhaseCounts       map[string]int `json:"phase_counts"`
	KillStepMin       int            `json:"kill_step_min"`
	KillStepMax       int            `json:"kill_step_max"`
	DistinctKillSteps int            `json:"distinct_kill_steps"`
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
	KillPoint    string      `json:"kill_point_distribution"`
	RecoveryDef  string      `json:"recovery_definition"`
	ProviderCost string      `json:"provider_cost"`
	Seed         int64       `json:"seed"`
	Runs         []runResult `json:"runs"`
	Summary      summary     `json:"summary"`
}

// pickKillPoint draws one run's kill step and phase from rng. One
// draw in four lands in the email-effect window (step 19); the
// rest land after a uniformly chosen step's commit.
func pickKillPoint(rng *rand.Rand, steps int) (step int, phase string) {
	if rng.Intn(4) == 0 {
		return steps - 1, phaseAfterEmailEffect
	}
	return rng.Intn(steps), phaseAfterStepCommit
}

// duplicateEffects is DESIGN.md's per-run term: accepted effects
// beyond the first, floored at zero.
func duplicateEffects(effects int) int {
	if effects <= 1 {
		return 0
	}
	return effects - 1
}

// tokenAccounting splits resume LLM re-calls into tokens re-spent
// (step already had a committed LLM_COMPLETED record before the
// kill: a replay failure) and in-flight re-calls (called before
// the kill but never completed: the response was lost, counted
// separately per DESIGN.md). callsBefore and callsOnResume are
// per-step call counts from the two agent lifetimes; completed
// holds the LLM steps whose completion committed before the kill;
// tokens is the recorded token total per step.
func tokenAccounting(callsBefore, callsOnResume map[string]int, completed map[string]bool, tokens map[string]int) (respent, inflightRecalls, inflightTokens int) {
	for step, resumeCalls := range callsOnResume {
		if resumeCalls == 0 {
			continue
		}
		switch {
		case completed[step]:
			respent += resumeCalls * tokens[step]
		case callsBefore[step] > 0:
			inflightRecalls += resumeCalls
			inflightTokens += resumeCalls * tokens[step]
		}
	}
	return respent, inflightRecalls, inflightTokens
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

func summarize(runs []runResult) summary {
	s := summary{Runs: len(runs), PhaseCounts: map[string]int{}}
	var recoveries, elections []float64
	completed := 0
	stepsSeen := map[int]bool{}
	for i, r := range runs {
		recoveries = append(recoveries, r.RecoveryMs)
		elections = append(elections, r.ElectionMs)
		s.DuplicateEffects += r.DuplicateEffects
		s.TokensRespent += r.TokensRespent
		s.InflightRecalls += r.InflightRecalls
		s.InflightTokens += r.InflightTokens
		if r.Reconciled {
			s.ReconciledRuns++
		}
		s.PhaseCounts[r.Phase]++
		stepsSeen[r.KillStep] = true
		if i == 0 || r.KillStep < s.KillStepMin {
			s.KillStepMin = r.KillStep
		}
		if i == 0 || r.KillStep > s.KillStepMax {
			s.KillStepMax = r.KillStep
		}
		if r.Completed {
			completed++
		}
	}
	s.DistinctKillSteps = len(stepsSeen)
	if len(runs) > 0 {
		s.CompletionRate = float64(completed) / float64(len(runs))
	}
	sort.Float64s(recoveries)
	sort.Float64s(elections)
	s.RecoveryP50Ms = nearestRank(recoveries, 50)
	s.RecoveryP99Ms = nearestRank(recoveries, 99)
	s.ElectionP50Ms = nearestRank(elections, 50)
	s.ElectionP99Ms = nearestRank(elections, 99)
	return s
}

// timedStore wraps the new leader during resume and records when
// the first journal append commits and is acknowledged, which is
// the end of DESIGN.md's recovery interval.
type timedStore struct {
	demo.Store
	firstAppendAt time.Time
}

func (t *timedStore) Append(rec journal.Record) (journal.AppendResult, error) {
	res, err := t.Store.Append(rec)
	if err == nil && t.firstAppendAt.IsZero() {
		t.firstAppendAt = time.Now()
	}
	return res, err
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

func (c *cluster) waitJournalLen(i int, runID string, want int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		state, err := c.nodes[i].LocalGetRun(runID)
		if err == nil && state.JournalLength == want {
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

func runBench(runs int, seed int64) (*report, error) {
	base, err := os.MkdirTemp("", "relay-chaos-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(base)

	c, err := newCluster(base)
	if err != nil {
		return nil, err
	}
	defer c.shutdown()

	stepNames := demo.StepNames()
	llmSteps := demo.LLMStepNames()
	probe, err := demo.NewRecordedLLM()
	if err != nil {
		return nil, err
	}
	tokens := map[string]int{}
	for _, name := range llmSteps {
		tokens[name] = probe.TokensFor(name)
	}

	rep := &report{
		Benchmark:    "chaos leader-kill demo runs",
		GeneratedAt:  time.Now().UTC().Format(time.RFC3339),
		GoVersion:    runtime.Version(),
		Machine:      runtime.GOOS + "/" + runtime.GOARCH,
		ClusterNodes: 3,
		Transport:    "TCP localhost, in-process nodes",
		KillMethod:   "Raft shutdown of the leader node (not SIGKILL); agent stops at the kill point and a fresh lifetime resumes",
		KillPoint:    "3/4 after a uniformly chosen step commit (steps 0-19), 1/4 after the email effect before TOOL_OUTCOME",
		RecoveryDef:  "kill issued to first journal append committed and acknowledged by the new leader during resume",
		ProviderCost: "$0 (recorded LLM responses, mock email tool)",
		Seed:         seed,
	}
	rng := rand.New(rand.NewSource(seed))

	for run := 0; run < runs; run++ {
		killStep, phase := pickKillPoint(rng, len(stepNames))
		runID := fmt.Sprintf("chaos-run-%d", run)
		leaderIdx, leader, err := c.leader(20 * time.Second)
		if err != nil {
			return nil, err
		}
		outbox, err := demo.OpenFileOutbox(filepath.Join(base, runID+"-outbox.json"))
		if err != nil {
			return nil, err
		}
		llmBefore, err := demo.NewRecordedLLM()
		if err != nil {
			return nil, err
		}
		opts := demo.Options{
			RunID: runID, Topic: "raft journaling", To: "a@example.com",
			CrashAfterStep: -1,
		}
		if phase == phaseAfterEmailEffect {
			opts.CrashAfterEmailEffect = true
		} else {
			opts.CrashAfterStep = killStep
		}
		before, err := demo.Run(leader, llmBefore, outbox, opts)
		if !errors.Is(err, demo.ErrSimulatedCrash) {
			return nil, fmt.Errorf("run %d first lifetime: err %v, want simulated crash", run, err)
		}
		// LLM steps executed in the first lifetime had their
		// LLM_COMPLETED record committed before the kill point:
		// crash-after-step fires after the commit, and the email
		// window is after every LLM step.
		completedLLM := map[string]bool{}
		for _, name := range before.Executed {
			if tokens[name] > 0 {
				completedLLM[name] = true
			}
		}
		callsBefore := map[string]int{}
		for _, name := range llmSteps {
			callsBefore[name] = llmBefore.CallsFor(name)
		}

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

		llmResume, err := demo.NewRecordedLLM()
		if err != nil {
			return nil, err
		}
		timed := &timedStore{Store: newLeader}
		resumed, err := demo.Run(timed, llmResume, outbox, demo.Options{
			RunID: runID, Topic: "raft journaling", To: "a@example.com",
			CrashAfterStep: -1,
		})
		if err != nil {
			return nil, fmt.Errorf("run %d resume: %w", run, err)
		}
		if timed.firstAppendAt.IsZero() {
			return nil, fmt.Errorf("run %d resume made no journal append", run)
		}
		recovery := timed.firstAppendAt.Sub(killAt)
		state, err := newLeader.GetRun(runID)
		if err != nil {
			return nil, fmt.Errorf("run %d GetRun: %w", run, err)
		}
		completed := state.Status == journal.RunStatusCompleted && resumed.Output != ""

		callsResume := map[string]int{}
		for _, name := range llmSteps {
			callsResume[name] = llmResume.CallsFor(name)
		}
		respent, inflight, inflightTokens := tokenAccounting(callsBefore, callsResume, completedLLM, tokens)

		// Restart the killed node; it must catch up to the full
		// journal before the next run kills a leader again.
		catchUpAt := time.Now()
		node, err := raftjournal.New(c.configs[leaderIdx])
		if err != nil {
			return nil, fmt.Errorf("run %d restart killed node: %w", run, err)
		}
		c.nodes[leaderIdx] = node
		c.alive[leaderIdx] = true
		if err := c.waitJournalLen(leaderIdx, runID, state.JournalLength, 20*time.Second); err != nil {
			return nil, fmt.Errorf("run %d: %w", run, err)
		}
		catchUp := time.Since(catchUpAt)

		effects := outbox.Effects()
		rep.Runs = append(rep.Runs, runResult{
			Run:                run,
			RunID:              runID,
			KillStep:           killStep,
			KillStepName:       stepNames[killStep],
			Phase:              phase,
			KilledLeader:       c.configs[leaderIdx].ID,
			NewLeader:          newLeader.ID(),
			ElectionMs:         ms(election),
			RecoveryMs:         ms(recovery),
			CatchUpMs:          ms(catchUp),
			EffectAttempts:     outbox.Attempts(),
			Effects:            effects,
			DuplicateEffects:   duplicateEffects(effects),
			Reconciled:         resumed.Reconciled,
			LLMCallsBeforeKill: llmBefore.Calls(),
			LLMCallsOnResume:   llmResume.Calls(),
			TokensRespent:      respent,
			InflightRecalls:    inflight,
			InflightTokens:     inflightTokens,
			Completed:          completed,
		})
		fmt.Printf("run %d: kill step %d (%s, %s), killed %s, new leader %s, election %.1f ms, recovery %.1f ms, effects %d, tokens respent %d, completed %v\n",
			run, killStep, stepNames[killStep], phase, c.configs[leaderIdx].ID, newLeader.ID(),
			ms(election), ms(recovery), effects, respent, completed)
	}

	rep.Summary = summarize(rep.Runs)
	return rep, nil
}

func main() {
	runs := flag.Int("runs", 200, "chaos runs")
	seed := flag.Int64("seed", 20261224, "kill-point random seed, recorded in the results")
	out := flag.String("out", "", "write raw JSON results to this path")
	gitSHA := flag.String("git-sha", "unknown", "git SHA recorded in the results")
	flag.Parse()

	rep, err := runBench(*runs, *seed)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos: %v\n", err)
		os.Exit(1)
	}
	rep.GitSHA = *gitSHA
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos: encode results: %v\n", err)
		os.Exit(1)
	}
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "chaos: write %s: %v\n", *out, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %s\n", *out)
	}
	s := rep.Summary
	fmt.Printf("summary: %d runs, duplicate effects %d, completion %.0f%%, recovery p50 %.1f ms p99 %.1f ms, election p50 %.1f ms p99 %.1f ms, tokens respent %d, phases %v\n",
		s.Runs, s.DuplicateEffects, s.CompletionRate*100,
		s.RecoveryP50Ms, s.RecoveryP99Ms, s.ElectionP50Ms, s.ElectionP99Ms,
		s.TokensRespent, s.PhaseCounts)
	if s.DuplicateEffects > 0 || s.CompletionRate < 1 || s.TokensRespent > 0 {
		fmt.Fprintln(os.Stderr, "chaos: gated target missed (duplicate effects, incomplete runs, or tokens re-spent)")
		os.Exit(1)
	}
}
