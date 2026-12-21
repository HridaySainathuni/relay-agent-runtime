"""Local journal client semantics, mirroring the Go journal store."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from relay import (
    AppendHeader,
    DivergenceError,
    LeaseHeldError,
    LocalJournalClient,
    OutcomeConflictError,
    PayloadTooLargeError,
    RecordKind,
    StaleFencingTokenError,
    ToolIdempotencyMode,
    ToolOutcomeStatus,
    derive_idempotency_key,
    hash_json,
)


class LocalJournalTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "journal.json"
        self.now = [1_000_000]
        self.journal = LocalJournalClient(
            self.path, now_ms=lambda: self.now[0]
        )
        self.journal.start_run(
            run_id="run-1",
            start_idempotency_key="start-1",
            agent_name="agent",
            code_version="v1",
            input={"topic": "raft"},
        )
        lease = self.journal.acquire_run_lease("run-1", "owner", 30_000)
        self.token = lease.fencing_token

    def header(self, **overrides) -> AppendHeader:
        values = {
            "run_id": "run-1",
            "step_id": "run-1:0",
            "attempt": 1,
            "name": "send_email",
            "input_hash": hash_json({"to": "a@example.com"}),
            "fencing_token": self.token,
        }
        values.update(overrides)
        return AppendHeader(**values)

    def intent(self, header=None, key=None):
        return self.journal.append_tool_intent(
            header or self.header(),
            tool_call_id="run-1:0/tool/0",
            tool_name="send_email",
            idempotency_key=key
            or derive_idempotency_key(
                "run-1", "run-1:0/tool/0", "send_email", 0
            ),
            effect_epoch=0,
            arguments={"to": "a@example.com"},
            idempotency_mode=ToolIdempotencyMode.LOOKUP_BY_KEY,
        )


class TestLocalJournal(LocalJournalTestCase):
    def test_start_run_deduplicates_by_start_key(self):
        again = self.journal.start_run(
            run_id="some-other-id",
            start_idempotency_key="start-1",
            agent_name="agent",
            code_version="v1",
            input={"topic": "raft"},
        )
        self.assertTrue(again.deduplicated)
        self.assertEqual(again.run_id, "run-1")

    def test_duplicate_intent_returns_stored_record(self):
        first = self.intent()
        second = self.intent()
        self.assertFalse(first.deduplicated)
        self.assertTrue(second.deduplicated)
        self.assertEqual(second.record.seq, first.record.seq)
        page = self.journal.get_journal("run-1")
        self.assertEqual(len(page.records), 2)  # started + intent

    def test_duplicate_outcome_first_writer_wins(self):
        intent = self.intent()
        key = intent.record.idempotency_key
        outcome = self.journal.append_tool_outcome(
            self.header(),
            tool_call_id="run-1:0/tool/0",
            idempotency_key=key,
            status=ToolOutcomeStatus.SUCCEEDED,
            result={"message_id": "m1"},
        )
        again = self.journal.append_tool_outcome(
            self.header(),
            tool_call_id="run-1:0/tool/0",
            idempotency_key=key,
            status=ToolOutcomeStatus.SUCCEEDED,
            result={"message_id": "m1"},
        )
        self.assertTrue(again.deduplicated)
        self.assertEqual(again.record.seq, outcome.record.seq)
        with self.assertRaises(OutcomeConflictError):
            self.journal.append_tool_outcome(
                self.header(),
                tool_call_id="run-1:0/tool/0",
                idempotency_key=key,
                status=ToolOutcomeStatus.SUCCEEDED,
                result={"message_id": "different"},
            )

    def test_divergent_input_hash_rejected(self):
        self.intent()
        with self.assertRaises(DivergenceError):
            self.intent(
                header=self.header(
                    input_hash=hash_json({"to": "b@example.com"})
                )
            )

    def test_stale_fencing_token_rejected(self):
        with self.assertRaises(StaleFencingTokenError):
            self.intent(header=self.header(fencing_token=self.token + 9))

    def test_lease_held_until_expiry_then_takeover_fences(self):
        with self.assertRaises(LeaseHeldError):
            self.journal.acquire_run_lease("run-1", "other", 30_000)
        self.now[0] += 31_000
        lease = self.journal.acquire_run_lease("run-1", "other", 30_000)
        self.assertGreater(lease.fencing_token, self.token)
        with self.assertRaises(StaleFencingTokenError):
            self.intent()

    def test_journal_pagination_in_seq_order(self):
        for index in range(3):
            self.journal.append_step_completed(
                self.header(
                    step_id=f"run-1:{index}",
                    name=f"step-{index}",
                    input_hash=hash_json({"index": index}),
                ),
                {"index": index},
            )
        first = self.journal.get_journal("run-1", page_size=2)
        self.assertEqual([r.seq for r in first.records], [0, 1])
        self.assertTrue(first.has_more)
        second = self.journal.get_journal(
            "run-1", after_seq=first.next_after_seq, page_size=2
        )
        self.assertEqual([r.seq for r in second.records], [2, 3])
        self.assertFalse(second.has_more)

    def test_restart_survival_across_instances(self):
        self.intent()
        reopened = LocalJournalClient(self.path)
        page = reopened.get_journal("run-1")
        self.assertEqual(
            [r.kind for r in page.records],
            [RecordKind.RUN_STARTED, RecordKind.TOOL_INTENT],
        )
        self.assertEqual(reopened.get_run("run-1").journal_length, 2)

    def test_payload_cap_enforced(self):
        with self.assertRaises(PayloadTooLargeError):
            self.journal.append_step_completed(
                self.header(name="big", input_hash=hash_json({})),
                {"blob": "x" * (300 * 1024)},
            )


if __name__ == "__main__":
    unittest.main()
