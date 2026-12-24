package demo

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sync"
)

// Recorded LLM responses for the demo agent, per DESIGN.md
// "Streaming, fixtures, and spend": tests, the demo, and chaos runs
// replay recorded responses and spend $0. The $5 live-spend cap in
// relay/SPEC.md is never touched by this package; there is no live
// provider client here at all.
//
// A fixture is keyed by step name. The request that would have been
// sent is still canonicalized, hashed, and journaled in LLM_INTENT,
// so divergence checks on resume behave exactly as they would with a
// live provider. Only the transport is recorded.

//go:embed fixtures/recorded_llm.json
var recordedFixture []byte

// LLMResponse is one recorded LLM completion.
type LLMResponse struct {
	Content           string `json:"content"`
	Model             string `json:"model"`
	ProviderRequestID string `json:"provider_request_id"`
	PromptTokens      int    `json:"prompt_tokens"`
	CompletionTokens  int    `json:"completion_tokens"`
}

// RecordedLLM is a replay transport over the embedded fixture. It
// counts calls so tests and the demo can prove a resumed run
// re-spends no LLM calls on steps whose LLM_COMPLETED record is
// already journaled.
type RecordedLLM struct {
	mu        sync.Mutex
	responses map[string]LLMResponse
	calls     int
	byStep    map[string]int
}

// NewRecordedLLM loads the embedded recorded fixture.
func NewRecordedLLM() (*RecordedLLM, error) {
	var responses map[string]LLMResponse
	if err := json.Unmarshal(recordedFixture, &responses); err != nil {
		return nil, fmt.Errorf("demo: parse recorded LLM fixture: %w", err)
	}
	if len(responses) == 0 {
		return nil, fmt.Errorf("demo: recorded LLM fixture is empty")
	}
	return &RecordedLLM{responses: responses, byStep: map[string]int{}}, nil
}

// Call returns the recorded response for a step. A step with no
// recorded response is an error, never a live call.
func (r *RecordedLLM) Call(stepName string) (LLMResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	resp, ok := r.responses[stepName]
	if !ok {
		return LLMResponse{}, fmt.Errorf("demo: no recorded LLM response for step %q", stepName)
	}
	r.calls++
	r.byStep[stepName]++
	return resp, nil
}

// Calls is the total number of recorded-transport calls made through
// this instance. One instance models one process lifetime: a resume
// in a new process gets a fresh counter, and the sum across
// lifetimes is what must equal the number of LLM steps.
func (r *RecordedLLM) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// TokensFor is the recorded total token count (prompt plus
// completion) for one step, or 0 if the step has no fixture. The
// chaos bench multiplies re-calls of already-completed steps by
// this to report LLM tokens re-spent, per DESIGN.md.
func (r *RecordedLLM) TokensFor(stepName string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	resp, ok := r.responses[stepName]
	if !ok {
		return 0
	}
	return resp.PromptTokens + resp.CompletionTokens
}

// CallsFor is the number of calls made for one step name.
func (r *RecordedLLM) CallsFor(stepName string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byStep[stepName]
}
