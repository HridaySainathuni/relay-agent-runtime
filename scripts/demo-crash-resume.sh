#!/bin/sh
# Crash/resume demo for the 20-step Relay demo agent.
#
# Two scenarios, each in a fresh temp directory:
#   1. Crash after step 12 commits, then resume. Journaled steps
#      replay; the run completes and the email is sent once.
#   2. Crash after the email effect but before TOOL_OUTCOME commits,
#      then resume. The pending intent reconciles by idempotency key
#      lookup and no second email is sent.
#
# LLM responses are recorded fixtures: spend is $0. Set GO to the Go
# binary if `go` is not on PATH.
set -eu

GO=${GO:-go}
cd "$(dirname "$0")/.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Build first: `go run` would mask the demo's crash exit code.
"$GO" build -o "$work/relay-demo" ./cmd/relay-demo
run_demo() {
    "$work/relay-demo" "$@"
}

echo "=== Scenario 1: crash after step 12, then resume ==="
set +e
run_demo -db "$work/s1.db" -outbox "$work/s1-outbox.json" \
    -run-id demo-crash-step -crash-after-step 12
code=$?
set -e
if [ "$code" -ne 2 ]; then
    echo "expected simulated crash exit 2, got $code" >&2
    exit 1
fi
run_demo -db "$work/s1.db" -outbox "$work/s1-outbox.json" \
    -run-id demo-crash-step

echo
echo "=== Scenario 2: crash after email effect, before outcome ==="
set +e
run_demo -db "$work/s2.db" -outbox "$work/s2-outbox.json" \
    -run-id demo-crash-email -crash-after-email-effect
code=$?
set -e
if [ "$code" -ne 2 ]; then
    echo "expected simulated crash exit 2, got $code" >&2
    exit 1
fi
run_demo -db "$work/s2.db" -outbox "$work/s2-outbox.json" \
    -run-id demo-crash-email

echo
echo "=== Assert exactly one email effect per scenario ==="
python3 - "$work/s1-outbox.json" "$work/s2-outbox.json" <<'PY'
import json, sys
for path in sys.argv[1:]:
    with open(path) as f:
        outbox = json.load(f)
    effects = len(outbox["entries"])
    attempts = outbox["attempts"]
    print(f"{path}: effects={effects} attempts={attempts}")
    assert effects == 1, f"expected exactly 1 email effect, got {effects}"
    assert attempts == 1, f"expected exactly 1 send attempt, got {attempts}"
print("OK: side effect happened exactly once in both scenarios")
PY
