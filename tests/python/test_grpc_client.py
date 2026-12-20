"""gRPC client tests.

The error-mapping and retry tests run offline with a fake stub.
The coordinator integration test runs only when
RELAY_TEST_COORDINATOR_ADDR points at a running relay-coordinator,
for example:

    go run ./cmd/relay-coordinator -addr 127.0.0.1:50061 -db /tmp/j.db
    RELAY_TEST_COORDINATOR_ADDR=127.0.0.1:50061 \
        PYTHONPATH=src python3 -m unittest tests.python.test_grpc_client
"""

from __future__ import annotations

import os
import unittest
import uuid

try:
    import grpc
except ImportError:  # pragma: no cover - depends on environment
    grpc = None

from relay import (
    DivergenceError,
    GrpcJournalClient,
    JournalUnavailableError,
    Lookup,
    Relay,
    SimulatedCrash,
    step,
    tool,
)


@unittest.skipIf(grpc is None, "grpc extra not installed")
class TestGrpcErrorMapping(unittest.TestCase):
    def client(self) -> GrpcJournalClient:
        # A dummy channel: no network is touched because the stub
        # is replaced before any call.
        class FakeChannel:
            def unary_unary(self, *args, **kwargs):
                return lambda request, timeout=None: None

        return GrpcJournalClient(channel=FakeChannel(), max_retries=2,
                                 retry_backoff_seconds=0)

    def rpc_error(self, code, details):
        class FakeRpcError(grpc.RpcError):
            def code(self):
                return code

            def details(self):
                return details

        return FakeRpcError()

    def test_failed_precondition_detail_distinguishes_errors(self):
        client = self.client()
        error = client._map_error(
            self.rpc_error(
                grpc.StatusCode.FAILED_PRECONDITION,
                "journal: record diverges from the journaled step",
            )
        )
        self.assertIsInstance(error, DivergenceError)
        error = client._map_error(
            self.rpc_error(
                grpc.StatusCode.FAILED_PRECONDITION,
                "journal: step run-1:0 already has an intent under a "
                "different idempotency key",
            )
        )
        self.assertIsInstance(error, DivergenceError)

    def test_transient_failure_retried_with_identical_request(self):
        client = self.client()
        requests = []

        class FlakyStub:
            def GetRun(self, request, timeout=None):
                requests.append(request)
                if len(requests) < 3:
                    raise self_error
                return type(
                    "Response",
                    (),
                    {
                        "run_id": "run-1",
                        "status": client._pb2.RunStatus.RUNNING,
                        "journal_length": 4,
                        "lease_owner_id": "owner",
                        "fencing_token": 2,
                    },
                )()

        self_error = self.rpc_error(
            grpc.StatusCode.UNAVAILABLE, "no leader"
        )
        client._stub = FlakyStub()
        state = client.get_run("run-1")
        self.assertEqual(state.journal_length, 4)
        self.assertEqual(len(requests), 3)
        self.assertTrue(all(r is requests[0] for r in requests))

    def test_unavailable_after_retries_raises(self):
        client = self.client()
        error = self.rpc_error(grpc.StatusCode.UNAVAILABLE, "down")

        class DownStub:
            def GetRun(self, request, timeout=None):
                raise error

        client._stub = DownStub()
        with self.assertRaises(JournalUnavailableError):
            client.get_run("run-1")


@unittest.skipIf(grpc is None, "grpc extra not installed")
@unittest.skipUnless(
    os.environ.get("RELAY_TEST_COORDINATOR_ADDR"),
    "RELAY_TEST_COORDINATOR_ADDR not set",
)
class TestCoordinatorIntegration(unittest.TestCase):
    def test_crash_resume_against_real_coordinator(self):
        addr = os.environ["RELAY_TEST_COORDINATOR_ADDR"]
        run_id = f"py-sdk-{uuid.uuid4()}"
        calls = {"step": 0, "llm": 0, "tool_attempts": 0}
        outbox: dict[str, dict] = {}
        crash = {"armed": True}

        @step
        def plan(topic):
            calls["step"] += 1
            return {"plan": topic}

        def lookup(key):
            if key in outbox:
                return Lookup.found(outbox[key])
            return Lookup.not_found()

        @tool(side_effect=True, lookup=lookup)
        def send_email(to, *, idempotency_key):
            calls["tool_attempts"] += 1
            outbox.setdefault(
                idempotency_key, {"message_id": "m1", "to": to}
            )
            if crash["armed"]:
                crash["armed"] = False
                raise SimulatedCrash()
            return outbox[idempotency_key]

        def fake_model(request, *, idempotency_key):
            calls["llm"] += 1
            return {
                "content": "recorded",
                "usage": {"prompt_tokens": 5, "completion_tokens": 3},
                "provider_request_id": "fake-1",
            }

        def agent(run):
            planned = plan("raft")
            response = run.llm_call(
                fake_model,
                {"messages": [{"role": "user", "content": "raft?"}]},
                provider="fake",
                model="fake-1",
            )
            receipt = send_email("a@example.com")
            return {
                "planned": planned,
                "content": response["content"],
                "receipt": receipt,
            }

        with GrpcJournalClient(addr) as journal:
            relay = Relay(journal, agent_name="py-sdk-test",
                          heartbeat=False)
            with self.assertRaises(SimulatedCrash):
                relay.execute(agent, run_id=run_id, input={"topic": "raft"})
            output = relay.execute(
                agent, run_id=run_id, input={"topic": "raft"}
            )
            state = journal.get_run(run_id)

        self.assertEqual(output["content"], "recorded")
        self.assertEqual(calls, {"step": 1, "llm": 1, "tool_attempts": 1})
        self.assertEqual(len(outbox), 1)
        self.assertEqual(state.status, "completed")


if __name__ == "__main__":
    unittest.main()
