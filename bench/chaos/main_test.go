package main

import (
	"math/rand"
	"testing"
)

// The accounting tests pin DESIGN.md's metric definitions against
// hand-computed cases, so a harness bug cannot silently turn a
// duplicate effect or a re-spent token into a passing summary.

func TestDuplicateEffects(t *testing.T) {
	for effects, want := range map[int]int{0: 0, 1: 0, 2: 1, 5: 4} {
		if got := duplicateEffects(effects); got != want {
			t.Errorf("duplicateEffects(%d) = %d, want %d", effects, got, want)
		}
	}
}

func TestTokenAccounting(t *testing.T) {
	tokens := map[string]int{"plan": 66, "draft": 111, "revise": 128}
	// plan completed before the kill and was re-called on resume:
	// 66 tokens re-spent. draft was called before the kill but
	// never completed, then re-called: one in-flight re-call, 111
	// tokens, not re-spent. revise first ran on resume: neither.
	callsBefore := map[string]int{"plan": 1, "draft": 1, "revise": 0}
	callsResume := map[string]int{"plan": 1, "draft": 1, "revise": 1}
	completed := map[string]bool{"plan": true}
	respent, inflight, inflightTokens := tokenAccounting(callsBefore, callsResume, completed, tokens)
	if respent != 66 || inflight != 1 || inflightTokens != 111 {
		t.Errorf("tokenAccounting = respent %d, inflight %d, inflightTokens %d; want 66, 1, 111",
			respent, inflight, inflightTokens)
	}

	// Clean resume: completed steps replay, nothing is re-called.
	respent, inflight, inflightTokens = tokenAccounting(
		map[string]int{"plan": 1}, map[string]int{"plan": 0, "draft": 1},
		map[string]bool{"plan": true}, tokens)
	if respent != 0 || inflight != 0 || inflightTokens != 0 {
		t.Errorf("clean resume accounting = %d, %d, %d; want 0, 0, 0", respent, inflight, inflightTokens)
	}
}

func TestPickKillPointDeterministicAndCoversEmailWindow(t *testing.T) {
	draw := func() (steps []int, phases map[string]int) {
		rng := rand.New(rand.NewSource(20261224))
		phases = map[string]int{}
		for i := 0; i < 50; i++ {
			step, phase := pickKillPoint(rng, 20)
			if step < 0 || step >= 20 {
				t.Fatalf("kill step %d out of range", step)
			}
			if phase == phaseAfterEmailEffect && step != 19 {
				t.Fatalf("email-effect phase at step %d, want 19", step)
			}
			steps = append(steps, step)
			phases[phase]++
		}
		return steps, phases
	}
	steps1, phases1 := draw()
	steps2, _ := draw()
	for i := range steps1 {
		if steps1[i] != steps2[i] {
			t.Fatalf("same seed drew different kill steps at run %d: %d vs %d", i, steps1[i], steps2[i])
		}
	}
	if phases1[phaseAfterEmailEffect] == 0 {
		t.Error("50 seeded draws never hit the email-effect window")
	}
	if phases1[phaseAfterStepCommit] == 0 {
		t.Error("50 seeded draws never hit an after-step-commit kill")
	}
}

func TestSummarize(t *testing.T) {
	runs := []runResult{
		{KillStep: 3, Phase: phaseAfterStepCommit, RecoveryMs: 100, ElectionMs: 90, Effects: 1, Completed: true},
		{KillStep: 19, Phase: phaseAfterEmailEffect, RecoveryMs: 300, ElectionMs: 290, Effects: 2, DuplicateEffects: 1, Reconciled: true, TokensRespent: 66, Completed: true},
		{KillStep: 3, Phase: phaseAfterStepCommit, RecoveryMs: 200, ElectionMs: 190, Effects: 1, Completed: false},
	}
	s := summarize(runs)
	if s.Runs != 3 || s.DuplicateEffects != 1 || s.TokensRespent != 66 || s.ReconciledRuns != 1 {
		t.Errorf("summary totals wrong: %+v", s)
	}
	if s.CompletionRate != 2.0/3.0 {
		t.Errorf("completion rate %v, want 2/3 (incomplete runs count against it)", s.CompletionRate)
	}
	// Nearest-rank: p50 of [100 200 300] is 200, p99 is 300.
	if s.RecoveryP50Ms != 200 || s.RecoveryP99Ms != 300 {
		t.Errorf("recovery p50/p99 = %v/%v, want 200/300", s.RecoveryP50Ms, s.RecoveryP99Ms)
	}
	if s.PhaseCounts[phaseAfterStepCommit] != 2 || s.PhaseCounts[phaseAfterEmailEffect] != 1 {
		t.Errorf("phase counts wrong: %v", s.PhaseCounts)
	}
	if s.KillStepMin != 3 || s.KillStepMax != 19 || s.DistinctKillSteps != 2 {
		t.Errorf("kill step coverage wrong: min %d max %d distinct %d", s.KillStepMin, s.KillStepMax, s.DistinctKillSteps)
	}
}

// Two real chaos runs end to end on a 3-node cluster: the harness
// wiring (kill, election, resume, accounting) produces completed
// runs with one effect and no tokens re-spent.
func TestChaosHarnessTwoRuns(t *testing.T) {
	rep, err := runBench(2, 20261224)
	if err != nil {
		t.Fatalf("runBench: %v", err)
	}
	if rep.Summary.Runs != 2 || rep.Summary.CompletionRate != 1 {
		t.Errorf("summary = %+v, want 2 runs at 100%% completion", rep.Summary)
	}
	if rep.Summary.DuplicateEffects != 0 || rep.Summary.TokensRespent != 0 {
		t.Errorf("duplicate effects %d, tokens respent %d; want 0, 0",
			rep.Summary.DuplicateEffects, rep.Summary.TokensRespent)
	}
	for _, r := range rep.Runs {
		if r.Effects != 1 || r.RecoveryMs <= 0 || r.KilledLeader == r.NewLeader {
			t.Errorf("run %d wrong: %+v", r.Run, r)
		}
		if r.LLMCallsBeforeKill+r.LLMCallsOnResume != 11 {
			t.Errorf("run %d LLM calls before+resume = %d+%d, want 11 total (no step called twice)",
				r.Run, r.LLMCallsBeforeKill, r.LLMCallsOnResume)
		}
	}
}
