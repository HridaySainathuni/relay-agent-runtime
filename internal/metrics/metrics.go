// Package metrics holds Relay's Prometheus metrics, all prefixed
// relay_ per DESIGN.md.
//
// The coordinator records into these metrics; it is the one layer
// every run, step, lease grant, and journal append passes through,
// in both single-node and Raft-replicated mode. Work that talks to a
// journal store directly (the demo runner, the chaos harness) does
// not pass through the coordinator and is not counted here.
//
// Each Metrics value owns a private registry, so a coordinator built
// for a test never collides with a running server. Counters count
// events over the life of the process and reset on restart, which is
// the normal Prometheus counter contract; rate() handles the reset.
//
// Definitions that need care:
//
//   - A resume is a lease grant on a run whose journal already holds
//     more than RUN_STARTED, so the new owner replays prior progress
//     instead of starting fresh. A lease takeover is a grant to a
//     different owner than the previous holder.
//   - A duplicate side effect prevented is an event where the
//     journal-before-execute protocol stopped a second execution
//     path: a deduplicated tool intent or outcome append returned
//     the stored record instead of journaling a second one, or a
//     reconciled tool outcome resolved a pending intent by
//     idempotency key instead of blindly re-executing. It counts
//     protocol events, not proof that an effect would otherwise
//     have duplicated; the mock-tool effect count in the chaos
//     bench is that proof.
//   - Resume recovery time is the coordinator-observed segment of
//     recovery: lease grant on a resumed run to its first committed
//     journal append. It excludes failure detection and leader
//     election, so it is not the headline recovery time in
//     DESIGN.md, which the chaos harness measures from kill to
//     first acknowledged append.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// Mechanisms that count as a duplicate side effect prevented, used
// as the mechanism label value.
const (
	MechanismDeduplicatedToolIntent  = "deduplicated_tool_intent"
	MechanismDeduplicatedToolOutcome = "deduplicated_tool_outcome"
	MechanismReconciledOutcome       = "reconciled_outcome"
)

// Step outcomes, used as the outcome label value.
const (
	StepCompleted = "completed"
	StepFailed    = "failed"
)

// journalKinds is every record kind, for pre-initialising label
// values so the exposition shows zeroes before the first append.
var journalKinds = []journal.Kind{
	journal.KindRunStarted,
	journal.KindStepCompleted,
	journal.KindStepFailed,
	journal.KindToolIntent,
	journal.KindToolOutcome,
	journal.KindLLMIntent,
	journal.KindLLMCompleted,
	journal.KindRunCompleted,
	journal.KindRunFailed,
	journal.KindRunHalted,
}

// Metrics is the set of Prometheus metrics for one coordinator.
type Metrics struct {
	runsStarted   prometheus.Counter
	runsCompleted prometheus.Counter
	runsFailed    prometheus.Counter
	runsHalted    prometheus.Counter

	steps           *prometheus.CounterVec
	journalAppends  *prometheus.CounterVec
	appendLatency   *prometheus.HistogramVec
	appendDeduped   *prometheus.CounterVec
	resumes         prometheus.Counter
	leaseTakeovers  prometheus.Counter
	dupPrevented    *prometheus.CounterVec
	resumeRecovery  prometheus.Histogram
	reconciliations prometheus.Counter

	registry *prometheus.Registry
}

// New returns a Metrics value registered on a fresh private
// registry, with every label value initialised to zero so each
// series is visible in the exposition before the first event.
func New() *Metrics {
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "relay", Name: name, Help: help,
		})
	}
	m := &Metrics{
		runsStarted: counter("runs_started_total",
			"Total runs started. Deduplicated StartRun retries do not count."),
		runsCompleted: counter("runs_completed_total",
			"Total runs that reached RUN_COMPLETED."),
		runsFailed: counter("runs_failed_total",
			"Total runs that reached RUN_FAILED."),
		runsHalted: counter("runs_halted_total",
			"Total runs that reached RUN_HALTED."),
		steps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "relay", Name: "steps_total",
			Help: "Total pure steps journaled, by outcome. Tool and LLM steps count in relay_journal_appends_total by kind.",
		}, []string{"outcome"}),
		journalAppends: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "relay", Name: "journal_appends_total",
			Help: "Total journal records appended, by record kind. Deduplicated retries do not count; see relay_append_deduplicated_total.",
		}, []string{"kind"}),
		appendLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "relay", Name: "journal_append_latency_seconds",
			Help:    "Journal append latency at the coordinator, by record kind, including deduplicated retries.",
			Buckets: prometheus.DefBuckets,
		}, []string{"kind"}),
		appendDeduped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "relay", Name: "append_deduplicated_total",
			Help: "Total append retries deduplicated by the journal, by record kind. The stored record was returned and no second record was journaled.",
		}, []string{"kind"}),
		resumes: counter("run_resumes_total",
			"Total lease grants on runs whose journal already held progress beyond RUN_STARTED, so the owner resumed by replay."),
		leaseTakeovers: counter("run_lease_takeovers_total",
			"Total lease grants to a different owner than the previous holder of the run."),
		dupPrevented: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "relay", Name: "duplicate_side_effects_prevented_total",
			Help: "Total events where the journal-before-execute protocol stopped a second execution path for a tool call, by mechanism. Counts protocol events, not proven would-be duplicates.",
		}, []string{"mechanism"}),
		resumeRecovery: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "relay", Name: "resume_recovery_seconds",
			Help:    "Seconds from a resumed run's lease grant to its first committed journal append after the grant. Coordinator-observed segment of recovery; excludes failure detection and leader election.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		}),
		reconciliations: counter("reconciliations_total",
			"Total tool outcomes journaled as reconciled, resolving a pending intent by idempotency key on resume."),
		registry: prometheus.NewRegistry(),
	}
	m.registry.MustRegister(
		m.runsStarted, m.runsCompleted, m.runsFailed, m.runsHalted,
		m.steps, m.journalAppends, m.appendLatency, m.appendDeduped,
		m.resumes, m.leaseTakeovers, m.dupPrevented, m.resumeRecovery,
		m.reconciliations,
	)
	for _, outcome := range []string{StepCompleted, StepFailed} {
		m.steps.WithLabelValues(outcome)
	}
	for _, kind := range journalKinds {
		m.journalAppends.WithLabelValues(string(kind))
		m.appendLatency.WithLabelValues(string(kind))
		m.appendDeduped.WithLabelValues(string(kind))
	}
	for _, mechanism := range []string{
		MechanismDeduplicatedToolIntent,
		MechanismDeduplicatedToolOutcome,
		MechanismReconciledOutcome,
	} {
		m.dupPrevented.WithLabelValues(mechanism)
	}
	return m
}

// Registry returns the registry this Metrics value is registered on.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// Handler returns an HTTP handler serving the metrics in Prometheus
// text exposition format, for mounting on /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RunStarted counts one newly created run.
func (m *Metrics) RunStarted() { m.runsStarted.Inc() }

// RunTerminal counts one run reaching a terminal state. Unknown
// statuses are ignored.
func (m *Metrics) RunTerminal(status journal.RunStatus) {
	switch status {
	case journal.RunStatusCompleted:
		m.runsCompleted.Inc()
	case journal.RunStatusFailed:
		m.runsFailed.Inc()
	case journal.RunStatusHalted:
		m.runsHalted.Inc()
	}
}

// Append records one journal append attempt that reached the store:
// latency always, the appends counter only when a record was stored,
// and the deduplicated counter when a retry returned the stored
// record. A deduplicated tool intent or outcome also counts as a
// duplicate side effect prevented.
func (m *Metrics) Append(kind journal.Kind, deduplicated bool, latency time.Duration) {
	m.appendLatency.WithLabelValues(string(kind)).Observe(latency.Seconds())
	if !deduplicated {
		m.journalAppends.WithLabelValues(string(kind)).Inc()
		return
	}
	m.appendDeduped.WithLabelValues(string(kind)).Inc()
	switch kind {
	case journal.KindToolIntent:
		m.dupPrevented.WithLabelValues(MechanismDeduplicatedToolIntent).Inc()
	case journal.KindToolOutcome:
		m.dupPrevented.WithLabelValues(MechanismDeduplicatedToolOutcome).Inc()
	}
}

// Step counts one pure step outcome, completed or failed.
func (m *Metrics) Step(outcome string) {
	m.steps.WithLabelValues(outcome).Inc()
}

// Resume counts one lease grant that resumed a run with journaled
// progress. takeover is true when the previous holder was a
// different owner.
func (m *Metrics) Resume(takeover bool) {
	m.resumes.Inc()
	if takeover {
		m.leaseTakeovers.Inc()
	}
}

// LeaseTakeover counts a lease grant to a different owner than the
// previous holder, on a run with no journaled progress to resume.
func (m *Metrics) LeaseTakeover() { m.leaseTakeovers.Inc() }

// ReconciledOutcome counts one tool outcome journaled as
// reconciled: a pending intent resolved by idempotency key instead
// of blind re-execution, so it also counts as a duplicate side
// effect prevented.
func (m *Metrics) ReconciledOutcome() {
	m.reconciliations.Inc()
	m.dupPrevented.WithLabelValues(MechanismReconciledOutcome).Inc()
}

// ObserveResumeRecovery records the time from a resumed run's lease
// grant to its first committed append after the grant.
func (m *Metrics) ObserveResumeRecovery(d time.Duration) {
	if d < 0 {
		d = 0
	}
	m.resumeRecovery.Observe(d.Seconds())
}
