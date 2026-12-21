package demo

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// The mock email tool is the demo's one side effect. Per DESIGN.md,
// the exactly-once claim covers tools that accept an idempotency key
// and honor it, or support lookup by key. This mock does both, and
// its state lives in a file outside the journal, the way a real
// provider's state would: killing the agent process does not roll
// back a send that already happened, and the journal alone cannot
// prove whether it did. That gap is what reconciliation closes.

// EmailMessage is the argument set of the send_email tool.
type EmailMessage struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

// EmailReceipt is the result of a send. MessageID is derived from
// the idempotency key, so a deduplicated retry returns the original
// receipt.
type EmailReceipt struct {
	MessageID string `json:"message_id"`
	To        string `json:"to"`
	Subject   string `json:"subject"`
}

// EmailSender is the side-effect tool surface the demo runner uses:
// idempotent execution plus authoritative lookup by idempotency key
// (reconciliation mode 1 in DESIGN.md).
type EmailSender interface {
	Send(idempotencyKey string, msg EmailMessage) (EmailReceipt, error)
	Lookup(idempotencyKey string) (receipt EmailReceipt, found bool, err error)
}

type outboxEntry struct {
	Receipt EmailReceipt `json:"receipt"`
	Message EmailMessage `json:"message"`
}

type outboxState struct {
	// Entries is keyed by idempotency key. Its length is the number
	// of real effects: distinct emails actually sent.
	Entries map[string]outboxEntry `json:"entries"`
	// Attempts counts Send calls, including deduplicated retries.
	// Execution is at-least-once; effects must be exactly once.
	Attempts int `json:"attempts"`
}

// FileOutbox is a mock email provider persisted to a JSON file.
type FileOutbox struct {
	mu    sync.Mutex
	path  string
	state outboxState
}

// OpenFileOutbox opens (or creates) the outbox file at path. An
// existing file is loaded, so a resumed process sees sends made by
// the crashed one.
func OpenFileOutbox(path string) (*FileOutbox, error) {
	o := &FileOutbox{path: path, state: outboxState{Entries: map[string]outboxEntry{}}}
	raw, err := os.ReadFile(path)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, &o.state); err != nil {
			return nil, fmt.Errorf("demo: parse outbox %s: %w", path, err)
		}
		if o.state.Entries == nil {
			o.state.Entries = map[string]outboxEntry{}
		}
	case os.IsNotExist(err):
		if err := o.saveLocked(); err != nil {
			return nil, err
		}
	default:
		return nil, err
	}
	return o, nil
}

// Send delivers the message unless the idempotency key was already
// used, in which case it returns the original receipt and sends
// nothing new.
func (o *FileOutbox) Send(idempotencyKey string, msg EmailMessage) (EmailReceipt, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.state.Attempts++
	if entry, ok := o.state.Entries[idempotencyKey]; ok {
		if err := o.saveLocked(); err != nil {
			return EmailReceipt{}, err
		}
		return entry.Receipt, nil
	}
	sum := sha256.Sum256([]byte(idempotencyKey))
	receipt := EmailReceipt{
		MessageID: "mock-email-" + hex.EncodeToString(sum[:8]),
		To:        msg.To,
		Subject:   msg.Subject,
	}
	o.state.Entries[idempotencyKey] = outboxEntry{Receipt: receipt, Message: msg}
	if err := o.saveLocked(); err != nil {
		return EmailReceipt{}, err
	}
	return receipt, nil
}

// Lookup reports whether an effect already happened under this key.
// For this mock the answer is authoritative: the outbox file is the
// provider's own record, written before Send returns.
func (o *FileOutbox) Lookup(idempotencyKey string) (EmailReceipt, bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry, ok := o.state.Entries[idempotencyKey]
	return entry.Receipt, ok, nil
}

// Effects is the number of distinct emails actually sent.
func (o *FileOutbox) Effects() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.state.Entries)
}

// Attempts is the number of Send calls, deduplicated ones included.
func (o *FileOutbox) Attempts() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.state.Attempts
}

// Messages returns every sent message, for demo output and tests.
func (o *FileOutbox) Messages() []EmailMessage {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]EmailMessage, 0, len(o.state.Entries))
	for _, entry := range o.state.Entries {
		out = append(out, entry.Message)
	}
	return out
}

func (o *FileOutbox) saveLocked() error {
	raw, err := json.MarshalIndent(o.state, "", "  ")
	if err != nil {
		return err
	}
	if dir := filepath.Dir(o.path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := o.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, o.path)
}
