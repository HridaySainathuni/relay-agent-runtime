"""Offline SDK tests: local journal, fake model, mock tools. No network."""

from __future__ import annotations

import hashlib
import tempfile
import unittest
from pathlib import Path

from relay import (
    DefinitiveToolFailure,
    DivergenceError,
    LocalJournalClient,
    Lookup,
    RecordKind,
    Relay,
    RelayError,
    SerializationError,
    SimulatedCrash,
    UnreconciledIntentError,
    canonical_json,
    derive_idempotency_key,
    hash_json,
    step,
    tool,
)
from relay.errors import LLMCallError


class FakeModel:
    """Counts calls so tests can prove replay re-spends nothing."""

    def __init__(self, fail_first: bool = False) -> None:
        self.calls = 0
        self.keys: list[str] = []
        self.fail_first = fail_first

    def __call__(self, request, *, idempotency_key):
        self.calls += 1
        self.keys.append(idempotency_key)
        if self.fail_first and self.calls == 1:
            raise RuntimeError("provider unavailable")
        return {
            "content": f"answer to {request['messages'][0]['content']}",
            "usage": {"prompt_tokens": 11, "completion_tokens": 7},
            "provider_request_id": "fake-req-1",
        }


class MockEmail:
    """Idempotent mock provider: lookup by key, effects counted."""

    def __init__(self) -> None:
        self.outbox: dict[str, dict] = {}
        self.attempts = 0

    @property
    def effects(self) -> int:
        return len(self.outbox)

    def lookup(self, idempotency_key):
        if idempotency_key in self.outbox:
            return Lookup.found(self.outbox[idempotency_key])
        return Lookup.not_found()

    def send(self, to, body, idempotency_key):
        self.attempts += 1
        if idempotency_key not in self.outbox:
            self.outbox[idempotency_key] = {
                "message_id": f"mock-{len(self.outbox) + 1}",
                "to": to,
                "body": body,
            }
        return self.outbox[idempotency_key]


class SdkTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.journal_path = Path(self.tmp.name) / "journal.json"
        self.journal = LocalJournalClient(self.journal_path)
        self.relay = Relay(
            self.journal, agent_name="test-agent", heartbeat=False
        )

    def records(self, run_id: str = "run-1"):
        return self.journal.get_journal(run_id, page_size=1000).records

    def kinds(self, run_id: str = "run-1"):
        return [record.kind for record in self.records(run_id)]


class TestPureSteps(SdkTestCase):
    def test_step_journaled_once_and_resume_skips_completed(self):
        calls = {"plan": 0, "draft": 0}
        crash = {"armed": True}

        @step
        def plan(topic):
            calls["plan"] += 1
            return {"outline": [topic]}

        @step
        def draft(outline):
            calls["draft"] += 1
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return {"draft": outline["outline"][0]}

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1", input={"topic": "raft"}):
                draft(plan("raft"))

        # A fresh client instance models a new process lifetime.
        relay = Relay(
            LocalJournalClient(self.journal_path),
            agent_name="test-agent",
            heartbeat=False,
        )
        with relay.run(run_id="run-1", input={"topic": "raft"}) as run:
            output = draft(plan("raft"))
            run.set_output(output)

        self.assertEqual(output, {"draft": "raft"})
        self.assertEqual(calls, {"plan": 1, "draft": 2})
        completed = [
            r for r in self.records() if r.kind is RecordKind.STEP_COMPLETED
        ]
        self.assertEqual(len(completed), 2)
        self.assertEqual(
            [r.step_id for r in completed], ["run-1:0", "run-1:1"]
        )
        self.assertEqual(self.journal.get_run("run-1").status, "completed")

    def test_completed_run_replays_without_reexecuting(self):
        calls = 0

        @step
        def work(value):
            nonlocal calls
            calls += 1
            return value * 2

        for _ in range(2):
            with self.relay.run(run_id="run-1") as run:
                run.set_output(work(21))
        self.assertEqual(calls, 1)
        self.assertEqual(
            self.kinds().count(RecordKind.STEP_COMPLETED), 1
        )
        self.assertEqual(
            self.kinds().count(RecordKind.RUN_COMPLETED), 1
        )

    def test_nested_steps_get_deterministic_ids(self):
        calls = {"outer": 0, "inner": 0}

        @step
        def inner(value):
            calls["inner"] += 1
            return value + 1

        @step
        def outer(value):
            calls["outer"] += 1
            return inner(value) + inner(value)

        for _ in range(2):
            with self.relay.run(run_id="run-1") as run:
                run.set_output(outer(10))

        self.assertEqual(calls, {"outer": 1, "inner": 2})
        step_ids = [
            r.step_id
            for r in self.records()
            if r.kind is RecordKind.STEP_COMPLETED
        ]
        self.assertEqual(step_ids, ["run-1:0.0", "run-1:0.1", "run-1:0"])

    def test_divergence_on_changed_input_halts(self):
        calls = 0
        crash = {"armed": True}

        @step
        def work(value):
            nonlocal calls
            calls += 1
            return value

        @step
        def boom():
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return "ok"

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1"):
                work("original")
                boom()

        with self.assertRaises(DivergenceError):
            with self.relay.run(run_id="run-1"):
                work("changed")
                boom()

        self.assertEqual(calls, 1)
        self.assertEqual(self.journal.get_run("run-1").status, "halted")

    def test_non_json_output_rejected_at_journal_time(self):
        @step
        def bad():
            return {"values": {1, 2, 3}}

        with self.assertRaises(SerializationError):
            with self.relay.run(run_id="run-1"):
                bad()
        self.assertNotIn(RecordKind.STEP_COMPLETED, self.kinds())

    def test_step_outside_run_raises(self):
        @step
        def work():
            return 1

        with self.assertRaises(RelayError):
            work()

    def test_decorated_methods_drop_self_from_input(self):
        class Agent:
            def __init__(self):
                self.calls = 0

            @step
            def work(self, value):
                self.calls += 1
                return value + 1

        agent = Agent()
        for _ in range(2):
            with self.relay.run(run_id="run-1") as run:
                run.set_output(agent.work(41))
        self.assertEqual(agent.calls, 1)

    def test_step_retry_journals_each_attempt(self):
        calls = 0

        @step(max_attempts=3)
        def flaky():
            nonlocal calls
            calls += 1
            if calls < 3:
                raise ValueError("not yet")
            return "done"

        with self.relay.run(run_id="run-1") as run:
            run.set_output(flaky())
        self.assertEqual(calls, 3)
        failures = [
            r for r in self.records() if r.kind is RecordKind.STEP_FAILED
        ]
        self.assertEqual([r.attempt for r in failures], [1, 2])


class TestRecordedLlm(SdkTestCase):
    def test_first_run_records_resume_replays_zero_extra_calls(self):
        model = FakeModel()
        crash = {"armed": True}

        @step
        def after(response):
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return response["content"]

        def agent(run):
            response = run.llm_call(
                model,
                {"messages": [{"role": "user", "content": "raft?"}]},
                provider="fake",
                model="fake-1",
            )
            return after(response)

        with self.assertRaises(SimulatedCrash):
            self.relay.execute(agent, run_id="run-1")
        self.assertEqual(model.calls, 1)

        output = self.relay.execute(agent, run_id="run-1")
        self.assertEqual(output, "answer to raft?")
        # Replay made zero extra model calls.
        self.assertEqual(model.calls, 1)
        self.assertEqual(
            self.kinds().count(RecordKind.LLM_INTENT), 1
        )
        self.assertEqual(
            self.kinds().count(RecordKind.LLM_COMPLETED), 1
        )
        completed = [
            r for r in self.records() if r.kind is RecordKind.LLM_COMPLETED
        ][0]
        self.assertEqual(completed.payload["usage"]["total_tokens"], 18)
        self.assertEqual(
            completed.payload["provider_request_id"], "fake-req-1"
        )

    def test_pending_llm_intent_resends_under_same_key(self):
        model = FakeModel(fail_first=True)

        def agent(run):
            return run.llm_call(
                model,
                {"messages": [{"role": "user", "content": "hi"}]},
                provider="fake",
                model="fake-1",
            )["content"]

        with self.assertRaises(LLMCallError):
            self.relay.execute(agent, run_id="run-1")
        self.assertEqual(self.journal.get_run("run-1").status, "running")

        self.assertEqual(self.relay.execute(agent, run_id="run-1"),
                         "answer to hi")
        self.assertEqual(model.calls, 2)
        self.assertEqual(model.keys[0], model.keys[1])
        self.assertEqual(self.kinds().count(RecordKind.LLM_INTENT), 1)

    def test_llm_request_divergence_halts(self):
        model = FakeModel()
        crash = {"armed": True}

        def agent(run, prompt):
            response = run.llm_call(
                model,
                {"messages": [{"role": "user", "content": prompt}]},
                provider="fake",
                model="fake-1",
            )
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return response["content"]

        with self.assertRaises(SimulatedCrash):
            self.relay.execute(lambda run: agent(run, "one"),
                               run_id="run-1")
        with self.assertRaises(DivergenceError):
            self.relay.execute(lambda run: agent(run, "two"),
                               run_id="run-1")
        self.assertEqual(model.calls, 1)
        self.assertEqual(self.journal.get_run("run-1").status, "halted")


class TestTools(SdkTestCase):
    def test_side_effect_not_reexecuted_after_crash_after_effect(self):
        email = MockEmail()
        crash = {"armed": True}

        @tool(side_effect=True, lookup=email.lookup)
        def send_email(to, body, *, idempotency_key):
            receipt = email.send(to, body, idempotency_key)
            if crash["armed"]:
                crash["armed"] = False
                # Effect happened; TOOL_OUTCOME never journaled.
                raise SimulatedCrash()
            return receipt

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1"):
                send_email("a@example.com", "report")
        self.assertEqual(email.effects, 1)
        self.assertEqual(email.attempts, 1)
        self.assertNotIn(RecordKind.TOOL_OUTCOME, self.kinds())

        with self.relay.run(run_id="run-1") as run:
            receipt = send_email("a@example.com", "report")
            run.set_output(receipt)

        # Reconciled by lookup: no second execution, one effect.
        self.assertEqual(email.attempts, 1)
        self.assertEqual(email.effects, 1)
        outcome = [
            r for r in self.records() if r.kind is RecordKind.TOOL_OUTCOME
        ][0]
        self.assertTrue(outcome.payload["reconciled"])
        self.assertEqual(outcome.payload["status"], "succeeded")

    def test_crash_before_effect_executes_once_on_resume(self):
        email = MockEmail()
        crash = {"armed": True}

        @tool(side_effect=True, lookup=email.lookup)
        def send_email(to, body, *, idempotency_key):
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return email.send(to, body, idempotency_key)

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1"):
                send_email("a@example.com", "report")
        self.assertEqual(email.effects, 0)

        with self.relay.run(run_id="run-1") as run:
            run.set_output(send_email("a@example.com", "report"))
        self.assertEqual(email.attempts, 1)
        self.assertEqual(email.effects, 1)

    def test_idempotent_execute_reconciles_with_same_key(self):
        email = MockEmail()
        crash = {"armed": True}
        keys = []

        @tool(side_effect=True, idempotency="idempotent_execute")
        def send_email(to, body, *, idempotency_key):
            keys.append(idempotency_key)
            receipt = email.send(to, body, idempotency_key)
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return receipt

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1"):
                send_email("a@example.com", "report")
        with self.relay.run(run_id="run-1") as run:
            run.set_output(send_email("a@example.com", "report"))

        # Execution is at-least-once; the effect is exactly once.
        self.assertEqual(email.attempts, 2)
        self.assertEqual(email.effects, 1)
        self.assertEqual(keys[0], keys[1])

    def test_none_halt_stops_for_operator(self):
        effects = []
        crash = {"armed": True}

        @tool(side_effect=True, idempotency="none_halt")
        def charge(amount):
            effects.append(amount)
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return {"charged": amount}

        with self.assertRaises(SimulatedCrash):
            with self.relay.run(run_id="run-1"):
                charge(10)
        with self.assertRaises(UnreconciledIntentError):
            with self.relay.run(run_id="run-1"):
                charge(10)
        self.assertEqual(effects, [10])
        self.assertEqual(self.journal.get_run("run-1").status, "halted")

    def test_definitive_failure_increments_effect_epoch(self):
        keys = []

        @tool(
            side_effect=True,
            idempotency="idempotent_execute",
            max_attempts=2,
        )
        def send(to, *, idempotency_key):
            keys.append(idempotency_key)
            if len(keys) == 1:
                raise DefinitiveToolFailure("mailbox does not exist")
            return {"sent": to}

        with self.relay.run(run_id="run-1") as run:
            run.set_output(send("a@example.com"))

        self.assertEqual(len(keys), 2)
        self.assertNotEqual(keys[0], keys[1])
        intents = [
            r for r in self.records() if r.kind is RecordKind.TOOL_INTENT
        ]
        self.assertEqual(
            [r.payload["effect_epoch"] for r in intents], [0, 1]
        )
        outcomes = [
            r for r in self.records() if r.kind is RecordKind.TOOL_OUTCOME
        ]
        self.assertEqual(
            [r.payload["status"] for r in outcomes],
            ["failed_no_effect", "succeeded"],
        )

    def test_tool_declaration_is_checked(self):
        with self.assertRaises(ValueError):
            @tool(side_effect=True)  # lookup mode without lookup=
            def send(to, *, idempotency_key):
                return to

        with self.assertRaises(ValueError):
            @tool(side_effect=True, idempotency="idempotent_execute")
            def send_without_key(to):
                return to


class TestEncoding(unittest.TestCase):
    def test_canonical_json_sorts_keys_and_escapes_like_go(self):
        self.assertEqual(
            canonical_json({"b": 1, "a": "<x>&"}),
            b'{"a":"\\u003cx\\u003e\\u0026","b":1}',
        )
        self.assertEqual(
            hash_json({"a": 1}),
            hashlib.sha256(b'{"a":1}').hexdigest(),
        )

    def test_idempotency_key_derivation_matches_design(self):
        material = "run-1\x00run-1:2/tool/0\x00send_email\x000"
        expected = "relay:v1:" + hashlib.sha256(
            material.encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            derive_idempotency_key(
                "run-1", "run-1:2/tool/0", "send_email", 0
            ),
            expected,
        )


if __name__ == "__main__":
    unittest.main()
