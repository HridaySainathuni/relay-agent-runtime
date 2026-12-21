"""Process-kill resume test: SIGKILL a real subprocess mid-tool-call.

The child runs an agent against a local file journal. Its first
side-effect tool writes the effect to a file outbox, signals the
parent, then sleeps, so the parent can SIGKILL the process after
the effect happened but before TOOL_OUTCOME is journaled. A second
process lifetime resumes the same run. Each side effect must run
exactly once: the first reconciles by idempotency-key lookup, the
second executes once on resume. Offline, no network, no spend.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

CHILD = '''
import json
import sys
import time
from pathlib import Path

from relay import LocalJournalClient, Lookup, Relay, step, tool

workdir = Path(sys.argv[1])
mode = sys.argv[2]
journal_path = workdir / "journal.json"
outbox_path = workdir / "outbox.json"
attempts_path = workdir / "attempts.log"
ready_path = workdir / "effect-done"


def load_outbox():
    if outbox_path.exists():
        return json.loads(outbox_path.read_text())
    return {}


def lookup(idempotency_key):
    outbox = load_outbox()
    if idempotency_key in outbox:
        return Lookup.found(outbox[idempotency_key])
    return Lookup.not_found()


def record_effect(name, idempotency_key):
    with attempts_path.open("a") as fh:
        fh.write(name + "\\n")
    outbox = load_outbox()
    if idempotency_key not in outbox:
        outbox[idempotency_key] = {"effect": name}
        outbox_path.write_text(json.dumps(outbox))
    return outbox[idempotency_key]


@step
def plan(topic):
    return {"outline": [topic]}


@tool(side_effect=True, lookup=lookup)
def send_email(to, *, idempotency_key):
    receipt = record_effect("send_email", idempotency_key)
    if mode == "kill":
        # Effect is durable in the outbox; TOOL_OUTCOME is not yet
        # journaled. Signal the parent and hang until SIGKILL.
        ready_path.write_text("ready")
        time.sleep(60)
    return receipt


@tool(side_effect=True, lookup=lookup)
def charge_card(amount, *, idempotency_key):
    return record_effect("charge_card", idempotency_key)


def agent(run):
    planned = plan("raft")
    sent = send_email("a@example.com")
    charged = charge_card(10)
    return {"planned": planned, "sent": sent, "charged": charged}


relay = Relay(
    LocalJournalClient(journal_path),
    agent_name="kill-test-agent",
    owner_id="kill-test-worker",
    lease_duration_ms=1000,
    heartbeat=False,
)
result = relay.execute(agent, run_id="run-kill", input={"topic": "raft"})
print(json.dumps(result))
'''


class TestProcessKillResume(unittest.TestCase):
    def test_sigkill_mid_tool_resume_runs_each_effect_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp)
            child_path = workdir / "child_agent.py"
            child_path.write_text(CHILD)
            env = dict(os.environ)
            src = Path(__file__).resolve().parents[2] / "src"
            env["PYTHONPATH"] = str(src)

            proc = subprocess.Popen(
                [sys.executable, str(child_path), str(workdir), "kill"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                ready = workdir / "effect-done"
                deadline = time.time() + 30
                while not ready.exists():
                    if proc.poll() is not None:
                        _, stderr = proc.communicate()
                        self.fail(f"child exited early: {stderr}")
                    if time.time() > deadline:
                        self.fail("child never reached the kill point")
                    time.sleep(0.05)
                proc.send_signal(signal.SIGKILL)
                proc.communicate(timeout=10)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=10)
            self.assertEqual(proc.returncode, -signal.SIGKILL)

            # Second process lifetime resumes the same run.
            resumed = subprocess.run(
                [sys.executable, str(child_path), str(workdir), "resume"],
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(
                resumed.returncode, 0, msg=resumed.stderr
            )
            result = json.loads(resumed.stdout.strip())
            self.assertEqual(result["sent"], {"effect": "send_email"})
            self.assertEqual(
                result["charged"], {"effect": "charge_card"}
            )

            attempts = (
                (workdir / "attempts.log").read_text().splitlines()
            )
            self.assertEqual(
                attempts.count("send_email"), 1,
                "send_email executed more than once across SIGKILL",
            )
            self.assertEqual(
                attempts.count("charge_card"), 1,
                "charge_card executed more than once across SIGKILL",
            )
            outbox = json.loads((workdir / "outbox.json").read_text())
            self.assertEqual(len(outbox), 2)


if __name__ == "__main__":
    unittest.main()
