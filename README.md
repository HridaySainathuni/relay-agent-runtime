# Relay

Durable execution for LLM agents. Every step is journaled, LLM calls
are recorded, and tool side effects happen exactly once, even if a
node dies mid-run.

## Status

Milestone 2 in progress (step journal and single-node resume). The
architecture and measurement plan are in [DESIGN.md](DESIGN.md). The
BoltDB journal store is implemented in `internal/journal`: append
intent/outcome records, read a run journal in seq order, restart
survival, idempotency-key lookup, duplicate-append deduplication
that returns the stored record, reconciliation states, and run
leases with fencing tokens. The 20-step demo agent and its
single-node resume driver are implemented in `internal/demo`: a
research task with recorded LLM responses ending in a mock email
send, journaled step by step so a crash resumes instead of
restarting and the email effect happens exactly once. Single-node
only so far: no SDK, gRPC, or Raft replication yet, and the numbers
below are still targets, not results.

## Demo

Crash the demo agent mid-run and after its email send, then resume
it. Both scenarios assert exactly one email effect. Recorded LLM
responses keep spend at $0.

```sh
scripts/demo-crash-resume.sh
```

Or drive one process lifetime at a time:

```sh
go run ./cmd/relay-demo -crash-after-email-effect   # dies after the send
go run ./cmd/relay-demo                             # resumes, reconciles, completes
```

## Problem

Agents run for minutes or hours and call tools with side effects:
send email, write to a database, charge a card. A crash either loses
the run or repeats the side effect. General durable-execution engines
(Temporal, Restate, DBOS, Inngest) solve this for workflows. Relay is
built for agent loops: LLM calls are recorded so a resumed run
neither re-bills tokens nor diverges from the original path, and the
journal replicates through a Raft cluster.

## Planned shape

- Python SDK with `@step` and `@tool(side_effect=True)` decorators.
- Go coordinator storing the step journal, built on the
  [go-job-queue](https://github.com/HridaySainathuni/go-job-queue)
  Raft and BoltDB foundation.
- gRPC between the SDK and the coordinator.
- OpenTelemetry: one trace per run, across restarts.
- Prometheus metrics, Docker Compose for a 3-node cluster,
  toxiproxy for network faults in chaos tests.
- Demo agent: a 20-step research task ending in a mock email send.
  A chaos script kills the leader at a random step and the run
  resumes.

## Targets (not results yet)

Measured across 1,000 chaos runs with recorded LLM responses:

- 0 duplicate side effects
- 100% of runs complete
- Recovery p99 under 2 seconds
- 0 LLM tokens re-spent on resume
- Step overhead under 5 ms p50

Measurement scripts and raw results will live in `bench/`.

## Milestones

1. Design doc
2. Step journal and single-node resume
3. Python SDK with recorded LLM calls
4. Raft-replicated journal
5. Chaos benchmark and results writeup

## Spend cap

Chaos runs replay recorded LLM responses and cost $0. Any live demo
spend is capped at $5 total this month and needs approval before it happens.
