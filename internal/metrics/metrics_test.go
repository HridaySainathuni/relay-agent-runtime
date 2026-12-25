package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/metrics"
)

// scrape serves the exposition handler once and returns the body.
func scrape(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type = %q, want Prometheus text exposition", ct)
	}
	return rec.Body.String()
}

func wantLines(t *testing.T, body string, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("exposition missing line %q\n---\n%s", line, body)
		}
	}
}

// Every series is present at zero before the first event, so a
// dashboard or alert never has to handle a missing series.
func TestExpositionStartsAtZero(t *testing.T) {
	body := scrape(t, metrics.New())
	wantLines(t, body,
		"# TYPE relay_runs_started_total counter",
		"relay_runs_started_total 0",
		"relay_runs_completed_total 0",
		"relay_runs_failed_total 0",
		"relay_runs_halted_total 0",
		`relay_steps_total{outcome="completed"} 0`,
		`relay_steps_total{outcome="failed"} 0`,
		`relay_journal_appends_total{kind="TOOL_INTENT"} 0`,
		`relay_append_deduplicated_total{kind="TOOL_OUTCOME"} 0`,
		"relay_run_resumes_total 0",
		"relay_run_lease_takeovers_total 0",
		`relay_duplicate_side_effects_prevented_total{mechanism="reconciled_outcome"} 0`,
		"# TYPE relay_resume_recovery_seconds histogram",
		"relay_resume_recovery_seconds_count 0",
		`relay_journal_append_latency_seconds_count{kind="STEP_COMPLETED"} 0`,
		"relay_reconciliations_total 0",
	)
}

func TestExpositionCountsEvents(t *testing.T) {
	m := metrics.New()
	m.RunStarted()
	m.RunStarted()
	m.RunTerminal(journal.RunStatusCompleted)
	m.RunTerminal(journal.RunStatusHalted)
	m.Step(metrics.StepCompleted)
	m.Step(metrics.StepCompleted)
	m.Step(metrics.StepFailed)
	m.Append(journal.KindStepCompleted, false, 2*time.Millisecond)
	m.Append(journal.KindToolIntent, false, time.Millisecond)
	m.Append(journal.KindToolIntent, true, time.Millisecond)
	m.Append(journal.KindToolOutcome, true, time.Millisecond)
	m.Resume(true)
	m.Resume(false)
	m.LeaseTakeover()
	m.ReconciledOutcome()
	m.ObserveResumeRecovery(120 * time.Millisecond)

	body := scrape(t, m)
	wantLines(t, body,
		"relay_runs_started_total 2",
		"relay_runs_completed_total 1",
		"relay_runs_failed_total 0",
		"relay_runs_halted_total 1",
		`relay_steps_total{outcome="completed"} 2`,
		`relay_steps_total{outcome="failed"} 1`,
		// Deduplicated retries are not appends.
		`relay_journal_appends_total{kind="TOOL_INTENT"} 1`,
		`relay_journal_appends_total{kind="TOOL_OUTCOME"} 0`,
		`relay_append_deduplicated_total{kind="TOOL_INTENT"} 1`,
		`relay_append_deduplicated_total{kind="TOOL_OUTCOME"} 1`,
		"relay_run_resumes_total 2",
		// One resume takeover plus one plain takeover.
		"relay_run_lease_takeovers_total 2",
		`relay_duplicate_side_effects_prevented_total{mechanism="deduplicated_tool_intent"} 1`,
		`relay_duplicate_side_effects_prevented_total{mechanism="deduplicated_tool_outcome"} 1`,
		`relay_duplicate_side_effects_prevented_total{mechanism="reconciled_outcome"} 1`,
		"relay_reconciliations_total 1",
		"relay_resume_recovery_seconds_count 1",
		`relay_resume_recovery_seconds_bucket{le="0.25"} 1`,
		`relay_resume_recovery_seconds_bucket{le="0.1"} 0`,
		`relay_journal_append_latency_seconds_count{kind="TOOL_INTENT"} 2`,
	)
}

func BenchmarkAppend(b *testing.B) {
	m := metrics.New()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m.Append(journal.KindStepCompleted, false, time.Millisecond)
	}
}
