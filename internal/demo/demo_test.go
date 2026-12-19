package demo

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// harness models the two pieces of state that survive a process
// death: the journal database file and the mock provider's outbox
// file. reopen closes and reopens both, and hands back a fresh
// recorded-LLM transport, so a resume in a test goes through the
// same state a new process would see.
type harness struct {
	t         *testing.T
	dbPath    string
	outbox    string
	store     *journal.Store
	llm       *RecordedLLM
	email     *FileOutbox
	llmCalls  int // summed across process lifetimes
	sendTries int
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	h := &harness{
		t:      t,
		dbPath: filepath.Join(dir, "journal.db"),
		outbox: filepath.Join(dir, "outbox.json"),
	}
	h.open()
	t.Cleanup(func() { h.store.Close() })
	return h
}

func (h *harness) open() {
	h.t.Helper()
	store, err := journal.Open(h.dbPath)
	if err != nil {
		h.t.Fatalf("open journal: %v", err)
	}
	llm, err := NewRecordedLLM()
	if err != nil {
		h.t.Fatalf("recorded LLM: %v", err)
	}
	email, err := OpenFileOutbox(h.outbox)
	if err != nil {
		h.t.Fatalf("open outbox: %v", err)
	}
	h.store, h.llm, h.email = store, llm, email
}

// crashAndReopen simulates process death and restart: the store is
// closed and reopened from disk, the outbox is reloaded from its
// file, and the LLM transport starts with a fresh call counter.
func (h *harness) crashAndReopen() {
	h.t.Helper()
	h.llmCalls += h.llm.Calls()
	if err := h.store.Close(); err != nil {
		h.t.Fatalf("close journal: %v", err)
	}
	h.open()
}

func (h *harness) totalLLMCalls() int {
	return h.llmCalls + h.llm.Calls()
}

func baseOptions() Options {
	return Options{
		RunID:          "demo-run-1",
		Topic:          "durable execution for LLM agents",
		To:             "reader@example.com",
		CrashAfterStep: -1,
	}
}

func TestDemoCompletesTwentyStepsWithOneEmail(t *testing.T) {
	h := newHarness(t)
	result, err := Run(h.store, h.llm, h.email, baseOptions())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(Steps) != 20 {
		t.Fatalf("demo has %d steps, want 20", len(Steps))
	}
	if len(result.Executed) != 20 || len(result.Replayed) != 0 {
		t.Fatalf("executed %d replayed %d, want 20/0", len(result.Executed), len(result.Replayed))
	}
	if result.Executed[19] != "send_email" {
		t.Fatalf("last step = %q, want send_email", result.Executed[19])
	}
	if h.email.Effects() != 1 || h.email.Attempts() != 1 {
		t.Fatalf("email effects %d attempts %d, want 1/1", h.email.Effects(), h.email.Attempts())
	}
	if result.Email == nil || result.Email.To != "reader@example.com" {
		t.Fatalf("email receipt = %+v", result.Email)
	}
	if got := h.totalLLMCalls(); got != LLMStepCount() {
		t.Fatalf("recorded LLM calls = %d, want %d", got, LLMStepCount())
	}
	msgs := h.email.Messages()
	if len(msgs) != 1 || msgs[0].Body == "" {
		t.Fatalf("sent messages = %+v", msgs)
	}

	run, err := h.store.GetRun(result.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != journal.RunStatusCompleted {
		t.Fatalf("run status = %s, want completed", run.Status)
	}
	records, _, err := h.store.GetJournal(result.RunID, -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[journal.Kind]int{}
	for _, rec := range records {
		counts[rec.Kind]++
	}
	want := map[journal.Kind]int{
		journal.KindRunStarted:    1,
		journal.KindStepCompleted: 8,
		journal.KindLLMIntent:     LLMStepCount(),
		journal.KindLLMCompleted:  LLMStepCount(),
		journal.KindToolIntent:    1,
		journal.KindToolOutcome:   1,
		journal.KindRunCompleted:  1,
	}
	for kind, n := range want {
		if counts[kind] != n {
			t.Fatalf("journal %s count = %d, want %d (all: %v)", kind, counts[kind], n, counts)
		}
	}
}

// A crash after any journaled step, then a resume in a fresh
// process, completes the run with the email sent exactly once and
// no recorded LLM call repeated.
func TestCrashAfterStepThenResume(t *testing.T) {
	for _, crashAfter := range []int{0, 5, 12, 18, 19} {
		h := newHarness(t)
		opts := baseOptions()
		opts.CrashAfterStep = crashAfter
		if _, err := Run(h.store, h.llm, h.email, opts); !errors.Is(err, ErrSimulatedCrash) {
			t.Fatalf("crash after step %d: err = %v, want ErrSimulatedCrash", crashAfter, err)
		}
		h.crashAndReopen()

		result, err := Run(h.store, h.llm, h.email, baseOptions())
		if err != nil {
			t.Fatalf("crash after step %d: resume: %v", crashAfter, err)
		}
		if len(result.Replayed) != crashAfter+1 {
			t.Fatalf("crash after step %d: replayed %d steps, want %d",
				crashAfter, len(result.Replayed), crashAfter+1)
		}
		if len(result.Executed)+len(result.Replayed) != 20 {
			t.Fatalf("crash after step %d: executed %d + replayed %d != 20",
				crashAfter, len(result.Executed), len(result.Replayed))
		}
		if h.email.Effects() != 1 {
			t.Fatalf("crash after step %d: email effects = %d, want exactly 1",
				crashAfter, h.email.Effects())
		}
		if h.email.Attempts() != 1 {
			t.Fatalf("crash after step %d: send attempts = %d, want 1",
				crashAfter, h.email.Attempts())
		}
		if got := h.totalLLMCalls(); got != LLMStepCount() {
			t.Fatalf("crash after step %d: total LLM calls = %d, want %d (none re-spent)",
				crashAfter, got, LLMStepCount())
		}
	}
}

// The worst crash window: the email effect happened, TOOL_OUTCOME
// did not commit. Resume must reconcile by idempotency key lookup,
// record the outcome as reconciled, and not send again.
func TestCrashAfterEmailEffectReconcilesWithoutResend(t *testing.T) {
	h := newHarness(t)
	opts := baseOptions()
	opts.CrashAfterEmailEffect = true
	if _, err := Run(h.store, h.llm, h.email, opts); !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("err = %v, want ErrSimulatedCrash", err)
	}
	if h.email.Effects() != 1 {
		t.Fatalf("effects after crash = %d, want 1 (send already happened)", h.email.Effects())
	}
	pending, err := h.store.PendingIntents(opts.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].Name != "send_email" {
		t.Fatalf("pending intents = %+v, want the send_email intent", pending)
	}
	h.crashAndReopen()

	result, err := Run(h.store, h.llm, h.email, baseOptions())
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !result.Reconciled {
		t.Fatal("resume did not report reconciliation")
	}
	if h.email.Effects() != 1 || h.email.Attempts() != 1 {
		t.Fatalf("after resume effects %d attempts %d, want 1/1",
			h.email.Effects(), h.email.Attempts())
	}
	state, err := h.store.StepState(opts.RunID, opts.RunID+":19")
	if err != nil {
		t.Fatal(err)
	}
	if state.State != journal.StateOutcomeRecorded {
		t.Fatalf("send_email state = %s, want outcome_recorded", state.State)
	}
	var payload struct {
		Status     string `json:"status"`
		Reconciled bool   `json:"reconciled"`
	}
	if err := json.Unmarshal(state.Outcome.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Status != journal.OutcomeSucceeded || !payload.Reconciled {
		t.Fatalf("outcome payload = %+v, want succeeded + reconciled", payload)
	}
	if got := h.totalLLMCalls(); got != LLMStepCount() {
		t.Fatalf("total LLM calls = %d, want %d", got, LLMStepCount())
	}
}

// Re-running a completed run replays everything and sends nothing.
func TestRerunCompletedRunReplaysAll(t *testing.T) {
	h := newHarness(t)
	if _, err := Run(h.store, h.llm, h.email, baseOptions()); err != nil {
		t.Fatal(err)
	}
	h.crashAndReopen()
	result, err := Run(h.store, h.llm, h.email, baseOptions())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Replayed) != 20 || len(result.Executed) != 0 {
		t.Fatalf("replayed %d executed %d, want 20/0", len(result.Replayed), len(result.Executed))
	}
	if h.email.Effects() != 1 || h.email.Attempts() != 1 {
		t.Fatalf("effects %d attempts %d, want 1/1", h.email.Effects(), h.email.Attempts())
	}
	if h.llm.Calls() != 0 {
		t.Fatalf("LLM calls on replay = %d, want 0", h.llm.Calls())
	}
}

// Changing the topic under the same run ID after steps have
// journaled is divergence: resume fails and executes nothing
// further, in particular it does not send the email.
func TestResumeWithChangedTopicDiverges(t *testing.T) {
	h := newHarness(t)
	opts := baseOptions()
	opts.CrashAfterStep = 3
	if _, err := Run(h.store, h.llm, h.email, opts); !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("err = %v, want ErrSimulatedCrash", err)
	}
	h.crashAndReopen()
	changed := baseOptions()
	changed.Topic = "a different topic entirely"
	if _, err := Run(h.store, h.llm, h.email, changed); !errors.Is(err, journal.ErrDivergence) {
		t.Fatalf("err = %v, want ErrDivergence", err)
	}
	if h.email.Effects() != 0 {
		t.Fatalf("email effects = %d, want 0 after divergence", h.email.Effects())
	}
}

// The mock provider itself dedupes by idempotency key, which is the
// property the exactly-once claim relies on for this tool.
func TestFileOutboxDedupesByKey(t *testing.T) {
	h := newHarness(t)
	msg := EmailMessage{To: "reader@example.com", Subject: "s", Body: "b"}
	first, err := h.email.Send("key-1", msg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := h.email.Send("key-1", msg)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("receipts differ: %+v vs %+v", first, second)
	}
	if h.email.Effects() != 1 || h.email.Attempts() != 2 {
		t.Fatalf("effects %d attempts %d, want 1/2", h.email.Effects(), h.email.Attempts())
	}
	if _, found, err := h.email.Lookup("key-1"); err != nil || !found {
		t.Fatalf("lookup key-1: found %v err %v", found, err)
	}
	if _, found, err := h.email.Lookup("never-sent"); err != nil || found {
		t.Fatalf("lookup never-sent: found %v err %v", found, err)
	}
}
