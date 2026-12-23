package coordinator

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator/relayv1"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

// notLeaderStore stands in for a Raft follower: every operation
// fails with the leader hint, as raftjournal.Node does.
type notLeaderStore struct{}

func (notLeaderStore) err() error {
	return &journal.NotLeaderError{LeaderID: "node1", LeaderAddress: "127.0.0.1:7001"}
}
func (s notLeaderStore) StartRun(journal.StartRunRequest) (journal.AppendResult, error) {
	return journal.AppendResult{}, s.err()
}
func (s notLeaderStore) Append(journal.Record) (journal.AppendResult, error) {
	return journal.AppendResult{}, s.err()
}
func (s notLeaderStore) GetRun(string) (journal.RunState, error) {
	return journal.RunState{}, s.err()
}
func (s notLeaderStore) GetJournal(string, int64, int) ([]journal.Record, bool, error) {
	return nil, false, s.err()
}
func (s notLeaderStore) AcquireLease(string, string, time.Duration) (int64, time.Time, error) {
	return 0, time.Time{}, s.err()
}
func (s notLeaderStore) RenewLease(string, string, int64, time.Duration) (time.Time, error) {
	return time.Time{}, s.err()
}
func (s notLeaderStore) ReleaseLease(string, string, int64) error { return s.err() }

// TestNotLeaderMapsToUnavailable pins the DESIGN.md error mapping:
// a follower answers UNAVAILABLE with the leader hint, for writes
// and replay reads alike.
func TestNotLeaderMapsToUnavailable(t *testing.T) {
	server := New(notLeaderStore{})
	ctx := context.Background()

	_, err := server.AppendStepCompleted(ctx, &relayv1.AppendStepCompletedRequest{
		Header:     &relayv1.AppendHeader{RunId: "run-1", StepId: "0"},
		OutputJson: []byte(`{"ok":true}`),
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("AppendStepCompleted code = %v, want Unavailable (err %v)", status.Code(err), err)
	}
	if !strings.Contains(err.Error(), "node1") || !strings.Contains(err.Error(), "127.0.0.1:7001") {
		t.Fatalf("error %q does not carry the leader hint", err)
	}

	_, err = server.GetJournal(ctx, &relayv1.GetJournalRequest{RunId: "run-1", AfterSeq: -1})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("GetJournal code = %v, want Unavailable (err %v)", status.Code(err), err)
	}
}
