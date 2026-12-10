# Relay design

Status: draft skeleton. This document gets completed and reviewed
before runtime code lands.

## Goals

- An agent run survives process and node crashes.
- Tool side effects execute exactly once per logical step.
- LLM calls are recorded; resume replays them instead of re-billing
  tokens or diverging.
- Overhead per step stays small enough for interactive agents.

## Non-goals

- A general-purpose workflow engine. No timers, signals, or child
  workflows beyond what agent loops need.
- Exactly-once delivery to external systems that do not accept an
  idempotency key. Those get at-least-once plus a dedupe record.

## Architecture sketch

- Python SDK: `@step` marks a journaled unit of work;
  `@tool(side_effect=True)` marks a call that must not repeat.
- Go coordinator: owns the step journal, run state, and leader
  election through the go-job-queue Raft foundation.
- Journal entries: run id, step id, input hash, recorded LLM
  request/response, side-effect intent, side-effect outcome.
- Resume: the SDK replays the journal, returns recorded results for
  completed steps, and continues from the first incomplete step.

## Exactly-once protocol (to be specified in full)

1. Write side-effect intent with a stable idempotency key.
2. Execute the tool call with that key.
3. Write the outcome.
4. On resume, an intent without an outcome is reconciled by key
   before any re-execution.

Open questions: reconciliation for tools without idempotency keys,
journal compaction, and how much of the LLM request to store.

## Metrics to measure

- Duplicate side effects across 1,000 chaos runs (target 0)
- Run completion rate (target 100%)
- Recovery time p50/p99 (target p99 under 2 s)
- LLM tokens re-spent on resume (target 0)
- Step overhead p50 (target under 5 ms)

Scripts and raw results go in `bench/`. No number enters the README
without a script that reproduces it.

## Kill criterion

If single-node resume does not work by the end of week 3, drop the
Raft integration and build on the queue API as it stands.
