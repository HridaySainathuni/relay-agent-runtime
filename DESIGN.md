# Relay design

Status: design only. No Relay runtime code exists yet. Every number
in this document that describes Relay behavior is a target, not a
result. Numbers that describe go-job-queue come from the committed
raw results in the go-job-queue `bench/` directory and say so where
they appear. This document is mirrored in both repos, as
`relay/DESIGN.md` in go-job-queue and as `DESIGN.md` in
relay-agent-runtime, and the two copies are kept identical. Paths
under `bench/` in the benchmark section refer to the Relay
implementation repo, whichever repo question 1 below settles on.

Relay is durable execution for LLM agents. An agent run is a sequence
of steps. Each step is journaled before its result is trusted, LLM
calls are recorded so a resumed run replays them instead of paying
for them again, and tool side effects such as sending email, writing
to a database, or charging a card happen exactly once per logical
step, even if a node dies mid-run. The Python SDK exposes `@step`
and `@tool(side_effect=True)` decorators. A Go coordinator owns the
step journal and replicates it through Raft. The SDK talks to the
coordinator over gRPC.

This document covers the journal record format and step IDs, the
exactly-once side-effect protocol, LLM record and replay, the SDK
to coordinator API, the final benchmark metrics and chaos scenarios,
the scope cut plan, and the open questions that need a decision
before implementation. It follows `relay/SPEC.md` in go-job-queue, which is the
source of truth for scope.

## What Relay builds on, and what it cannot reuse as-is

Relay reuses the go-job-queue foundation: Go, hashicorp/raft across
3 nodes, BoltDB persistence, idempotency keys, and Prometheus
metrics. Three limits of the queue as built shape this design, and
the design works around them instead of assuming them away.

1. Only enqueue replicates today. Lease, ack, and nack are local to
   each node, so replicas agree on which jobs exist and disagree on
   which jobs are done. Relay therefore does not model a step as a
   queue job consumed with lease and ack. Journal appends and run
   ownership are new Raft log command types, applied by the FSM on
   every replica, so the journal itself is the replicated state.
2. Snapshots carry no state today. `fsm.Snapshot` returns an empty
   snapshot and `fsm.Restore` discards what it receives, so log
   compaction and snapshot catch-up do not work yet. Relay needs a
   real FSM snapshot of the journal store before any claim about a
   lagging node catching up, and before the Raft log can be
   compacted. Until then the log is retained in full.
3. `cluster.Node.Enqueue` returns an unstored job ID when the
   idempotency key already exists. Every replica keeps the original
   job, but the caller receives the new ID. Relay appends must
   return the record the FSM actually stored, including on a
   deduplicated retry, and a test must pin that behavior. A caller
   that acts on an unstored ID is how duplicate side effects start.

The queue chaos results in go-job-queue `bench/results-chaos.json` (run Dec 11,
2026, in-process, in-memory stores and transports) pass all four
scenarios with 0 jobs lost and 0 duplicates. Kill leader recovery
was 1,916.6 ms in that single run. That number matters here because
the Relay recovery target is p99 under 2 seconds across 1,000 runs.
One in-process sample at 1,916.6 ms, with the library default
1 second election timeout, says the target is tight and may need
election timing work. It does not prove the target is reachable.

## Journal record format and step IDs

### Runs and step IDs

A run is one execution of an agent. The SDK creates the run with a
client-generated run ID, a UUID, and a client-supplied start
idempotency key. Starting the same run twice with the same start key
returns the existing run instead of creating a second one. That
covers the crash where the coordinator committed `RUN_STARTED` but
the SDK never saw the acknowledgement.

Step IDs are deterministic across replays. A step ID is assigned by
the SDK from the position of the step in the run, never from a
clock, a random source, or a coordinator counter:

```
step_id = run_id + ":" + path
path    = dot-separated ordinals, one per nesting level
```

The top-level steps of a run are `0`, `1`, `2`, and so on, in the
order the SDK first reaches them. A step inside a step appends its
own ordinal, so the second sub-step of top-level step 3 is `3.1`.
A parallel branch appends the branch index in spawn order, so the
first step of the second branch spawned inside step 3 is `3.1.0`.
Loops are just ordinals that keep counting. The tenth iteration of a
tool call in a loop is a different step from the ninth, with a
different step ID, and both effects are real.

Three rules make the IDs stable on resume:

- The ordinal counter for a scope increments once per logical step
  reached in that scope, in program order. Retrying a step does not
  increment it. The attempt number lives in the journal record, not
  in the step ID, so every attempt of a step shares one step ID.
- Control flow that decides which step comes next must depend only
  on journaled values: step outputs, recorded LLM responses, and
  tool outcomes. Wall-clock time, randomness, and environment reads
  that affect control flow must themselves be steps, so their values
  are journaled and replay returns the recorded value.
- Each step record stores the step name and a hash of its input.
  On replay, when the SDK reaches a step ID that already has a
  record, it checks name and input hash against the journal. A
  mismatch means the code or the inputs changed under a live run.
  The SDK halts the run in a divergence state and executes nothing
  further. It never silently reuses a recorded result for a
  different logical step, and it never re-executes a side effect
  under a step ID whose recorded input differs.

A tool call inside a step gets a tool call ID of
`step_id + "/tool/" + ordinal`, where the ordinal counts tool calls
within that step in program order. Tool calls that come from an LLM
response use the index of the tool call in the recorded response,
which is stable because the response itself is replayed verbatim.

### Record envelope

The journal is an append-only sequence of records per run. One
record is one Raft log entry. The coordinator assigns each record a
per-run sequence number, `seq`, starting at 0 and increasing by 1
with no gaps, when the FSM applies it. The Raft log index is the
global order across runs. Wall-clock timestamps are recorded for
debugging and metrics only. Nothing orders by them.

Every record carries the same envelope:

| Field | Meaning |
| --- | --- |
| `schema_version` | Record format version. Starts at 1. |
| `run_id` | The run this record belongs to. |
| `seq` | Per-run sequence number assigned by the coordinator. |
| `step_id` | Step the record belongs to. Empty for run records. |
| `parent_step_id` | Enclosing step, empty at the top level. |
| `kind` | Record kind, from the table below. |
| `attempt` | Attempt number for this step, starting at 1. |
| `name` | Step or tool name, for divergence checks and debugging. |
| `input_hash` | SHA-256 of the canonical encoding of the step or tool input. |
| `idempotency_key` | For tool and LLM records. Empty otherwise. |
| `fencing_token` | Run ownership epoch of the writer. See run leases. |
| `trace_id`, `span_id` | OpenTelemetry context. One trace per run, across restarts. |
| `created_at` | Coordinator wall-clock time. Informational only. |
| `payload` | Kind-specific body, encoded as described below. |

Record kinds:

| Kind | When it is written | Payload |
| --- | --- | --- |
| `RUN_STARTED` | Once, when the run is created. | Agent name, code version string, start idempotency key, run input. |
| `STEP_COMPLETED` | After a pure `@step` returns. | Step output. |
| `STEP_FAILED` | After a step raises. | Error type, message, retryable flag. |
| `TOOL_INTENT` | Before a side-effect tool executes. | Tool name, arguments, idempotency key, effect epoch. |
| `TOOL_OUTCOME` | After the tool call resolves. | Status, result or error, reconciled flag. |
| `LLM_INTENT` | Before an LLM call is sent. | Provider, model, request hash, idempotency key. |
| `LLM_COMPLETED` | After the LLM response arrives. | Full response, token usage, provider request ID. |
| `RUN_COMPLETED` | Once, when the agent returns. | Run output. |
| `RUN_FAILED` | Once, when the run gives up. | Error type, message, last step ID. |
| `RUN_HALTED` | On divergence or unreconciled intent. | Reason, step ID, detail for an operator. |

Pure steps write one record, after execution. If the process dies
before `STEP_COMPLETED` commits, resume re-executes the step. That
is safe only because a pure step has no side effects, which is the
contract of `@step`. Anything with a side effect must be a
`@tool(side_effect=True)`, which writes intent before execution and
outcome after. An undeclared side effect inside a pure step is
outside the guarantee, the same way a duplicate execution is
possible in the queue today when a lease expires under a slow
worker.

Payloads are canonical JSON. Step inputs and outputs, tool
arguments and results, and LLM requests and responses must be
JSON-serializable values. Python pickle is not used. It is unsafe to
load and unstable across code versions. The SDK rejects a
non-serializable step output at journal time with an error naming
the step, rather than storing something resume cannot read back.
Canonical encoding means sorted object keys and no insignificant
whitespace, so the same value hashes the same way on every replay.

Size limits: a single record payload is capped at 256 KiB in v1.
A larger payload fails the append with a clear error. Blob storage
for large payloads, with the journal holding a reference and a
hash, is an open question below, not v1 scope.

### Storage and deduplication in the FSM

The coordinator FSM applies journal commands to a BoltDB store with
four buckets:

- `runs`: run ID to run state, including status, current lease
  owner, fencing token, and next `seq`.
- `journal`: `(run_id, seq)` to the full record. This is the source
  of truth for replay and for `GetJournal`.
- `steps`: `(run_id, step_id)` to the latest known state of the
  step, including intent and outcome pointers for tool steps.
- `idempotency`: idempotency key to the record that first used it.

FSM apply is deterministic and deduplicating, because the SDK
retries appends when an acknowledgement is lost, and a retry must
not create a second record:

- Appending a `TOOL_INTENT` or `LLM_INTENT` for a step that already
  has an intent with the same idempotency key and the same input
  hash returns the stored record with `deduplicated=true`. The same
  step with a different input hash is a divergence error.
- Appending a `TOOL_OUTCOME` or `LLM_COMPLETED` for a step that
  already has an outcome returns the stored outcome. First writer
  wins. A conflicting second outcome is rejected and logged. It
  means two runners executed the same step, which the lease and
  fencing rules below are meant to prevent, and the journal keeps
  the first result either way.
- Appending `RUN_COMPLETED`, `RUN_FAILED`, or `RUN_HALTED` to a run
  already in a terminal state returns the stored terminal record.
- Every append carries the writer fencing token. An append with a
  stale token is rejected. See run leases.

The append response always returns the stored record, its `seq`,
and whether it was deduplicated. This is the direct fix for the
queue defect where a duplicate idempotency key returns an unstored
ID to the caller.

### Run leases and fencing

Only one SDK process drives a run at a time. The coordinator grants
a run lease to one owner with a fencing token that increments on
every grant. The owner heartbeats to renew. If the owner dies, the
lease expires and another process can acquire the run with a higher
token and resume it. Appends from the old owner carry the old token
and are rejected, so a zombie runner cannot write to the journal
after losing the run.

Fencing protects the journal. It cannot stop a zombie from calling
an external tool. What stops a duplicate effect in that case is the
idempotency key: the zombie and the new owner derive the same key
for the same logical tool call, so the external system sees one
effect. Lease duration and heartbeat interval are open questions
below. The starting point is a 10 second lease with a 3 second
heartbeat, both configurable.

## Exactly-once side effects

### The claim, stated precisely

Relay guarantees exactly-once effect for a tool call when the
external system accepts an idempotency key and honors it for at
least as long as the run can still be resumed, or when the tool
writes through a transaction that records the key with the effect,
such as a dedupe table in the same database. For a tool with
neither property, exactly-once is not achievable by any client-side
protocol, because a crash can always land after the effect and
before any record of it. Relay handles those tools with an explicit
per-tool policy, described below, and the README claim must name
this boundary. The benchmark mock email tool accepts an idempotency
key and supports lookup by key, so the benchmark target applies to
the supported case.

Execution itself is at-least-once. A tool call may be attempted more
than once. The effect happens once because every attempt carries
the same idempotency key.

### Idempotency key derivation

The idempotency key for a tool call is derived, never generated per
attempt:

```
key = "relay:v1:" + hex(sha256(
        run_id + "\x00" + tool_call_id + "\x00" + tool_name
        + "\x00" + str(effect_epoch)))
```

The key depends on the identity of the logical call, not on its
arguments. Two identical emails sent by two different steps are two
effects and get two keys. The same step replayed after a crash gets
the same key. Arguments are protected separately: the intent record
stores the argument hash, and resume refuses to execute or reconcile
a step whose recomputed argument hash differs from the journaled
one.

The effect epoch starts at 0. It increments only after a journaled
outcome that proves no effect happened, as defined under definitive
failure below. A retry after a definitive failure is a new logical
attempt at the effect and may need a fresh key, because some
providers cache the failure under the old key. An unknown outcome
never increments the epoch. The epoch is read from the journal on
resume, so it is deterministic across replays.

### Journal before execute

The protocol for one side-effect tool call:

1. SDK computes the step ID, tool call ID, argument hash, and
   idempotency key.
2. SDK appends `TOOL_INTENT` and waits for the commit
   acknowledgement. The acknowledgement means a Raft majority has
   the record. The SDK does not call the tool before this returns.
3. SDK executes the tool call, passing the idempotency key.
4. SDK appends `TOOL_OUTCOME` with the result and waits for the
   commit acknowledgement.
5. SDK returns the result to the agent code and moves on.

The alternative, execute then commit, was rejected. If the crash
lands after the effect and before the commit, resume has no record
that the call was ever attempted, no key to reconcile with, and no
choice but to execute again and duplicate the effect. Journal
before execute inverts the risk. The worst case is an intent with
no outcome, which resume can see and reconcile by key. The cost is
one extra journal write per tool call, which the step overhead
budget has to absorb.

### Crash windows

Every crash point in the protocol, and what resume does:

| Crash point | Journal state | Effect state | Resume behavior |
| --- | --- | --- | --- |
| Before intent commit | No intent | Not executed. The SDK never got the acknowledgement, so it never called the tool. | Execute the step normally. |
| Intent commit acknowledgement lost | Intent committed | Not executed | SDK retries the intent append, gets the stored record with `deduplicated=true`, then executes. No duplicate intent. |
| After intent commit, before or during tool call | Intent, no outcome | Unknown | Reconcile by key before any re-execution. See below. |
| After tool success, before outcome commit | Intent, no outcome | Effect happened | Reconcile by key. Lookup finds the effect, or re-execution with the same key returns the original result. Append the outcome with `reconciled=true`. |
| Outcome commit acknowledgement lost | Intent and outcome committed | Effect happened | SDK retries the outcome append and gets the stored outcome. First writer wins. |
| After outcome commit | Intent and outcome committed | Effect happened | Replay returns the recorded outcome. The tool is never called again. |
| Leader killed after intent commit | Intent on a Raft majority | Not yet executed, or unknown if the SDK had already called the tool | New leader has the intent. SDK redirects, reacquires or renews the run lease, and reconciles as above. |
| Leader killed before intent commit | No intent anywhere | Not executed | SDK retries the append against the new leader. Same step, same key. |

The load-bearing rule is step 2: no acknowledgement, no execution.
That rule is what makes "no intent in the journal" proof that the
effect did not happen, and it is why the SDK must treat an append
timeout as unknown and retry the append, never as permission to
proceed.

### Reconciliation on resume

When resume reaches a tool step with an intent and no outcome, it
reconciles before moving on. It never skips the step and never
blindly re-executes. The path depends on what the tool supports,
declared when the tool is registered:

1. Lookup by idempotency key. The tool provides a lookup that
   returns the original result for a key, or an authoritative
   not-found. Found means append `TOOL_OUTCOME` with the found
   result and `reconciled=true`. Authoritative not-found means the
   effect did not happen, so execute with the same key. A lookup
   that can lag behind the effect is not authoritative. If the
   tool cannot promise read-your-write lookup, it must not declare
   this mode, because a lagging not-found followed by re-execution
   is exactly how duplicates happen with providers that also do
   not dedupe on the key.
2. Idempotent execution, no lookup. Re-execute with the same key
   and the same arguments. The provider dedupes and returns the
   original result without a second effect. Append the outcome
   with `reconciled=true`.
3. Transactional tool. The effect and a dedupe row keyed by the
   idempotency key commit in one database transaction. Reconcile
   is a select on the dedupe table. Found returns the stored
   result. Not found means execute inside a transaction that
   inserts the dedupe row first, so a concurrent duplicate fails
   on the key constraint.
4. No idempotency support. The per-tool policy decides. The
   default is halt: the run enters `RUN_HALTED` with reason
   `unreconciled_intent`, and an operator decides whether the
   effect happened and records the outcome manually. This trades
   completion for safety. A tool may opt into `at_least_once`,
   which re-executes and accepts that a duplicate is possible, or
   `at_most_once`, which records the step as assumed-done without
   executing and accepts that the effect may never have happened.
   Both opt-ins are explicit in code, named in the run record, and
   excluded from the exactly-once claim.

A tool call timeout is an unknown outcome, not a failure. The SDK
does not retry a timed-out call with a new key, and it does not
record a failure. It reconciles by key, with backoff, until the
outcome is known or the run halts for an operator.

Definitive failure is narrower. It means the provider states the
effect did not happen, for example a validation error before
execution, or a lookup that authoritatively reports no effect for
the key. Only then does the SDK append `TOOL_OUTCOME` with status
`failed_no_effect`. A step retry after that outcome increments the
effect epoch and derives a fresh key. Any other error is unknown
and goes through reconciliation.

Retry policy for steps lives in the SDK. A failed step retries with
exponential backoff up to a per-step attempt cap, and each attempt
is journaled. The coordinator does not schedule retries. It stores
records and grants leases. Scheduling a resumed run after a crash
is the job of whoever runs the SDK, the same way the queue leaves
worker placement to the caller today.

## LLM call record and replay

An LLM call is a step with its own record kinds. The SDK wraps the
provider client. Agent code calls the wrapper, and the wrapper
decides whether the call is live or replayed. The step ID and
ordinal rules are the same as for any step, so the third LLM call
in a run is always the same step ID on every replay.

### Recording

1. The wrapper canonicalizes the request: provider, model,
   messages, tool schemas, and sampling parameters. It hashes the
   canonical form. Headers, API keys, and other credentials are
   never part of the request record.
2. The wrapper appends `LLM_INTENT` with the request hash and an
   idempotency key derived the same way as a tool key, with the
   LLM call ID in place of the tool call ID, and waits for the
   commit acknowledgement.
3. The wrapper sends the request to the provider, passing the
   idempotency key if the provider accepts one.
4. On response, the wrapper appends `LLM_COMPLETED` with the full
   response: content, tool calls, finish reason, token usage
   (prompt, completion, total), provider request ID, and latency.
   It waits for the commit acknowledgement before returning the
   response to agent code.

Returning the response to agent code only after the record commits
is what pins the run to one path. If agent code acted on a response
that was never journaled, a crash would resume into a different
response and a different run.

The full request is stored with the intent in v1, not only its
hash. That makes a run auditable and makes divergence checks
debuggable. It also means prompts, which can contain sensitive
data, sit in the journal. Redaction hooks in the SDK and a
hash-plus-blob option are open questions below. The record stores
what was sent after redaction hooks run, and the hash is computed
over the redacted form, so replay checks stay consistent.

### Replay

On resume, when the wrapper reaches an LLM step:

- `LLM_COMPLETED` exists and the recomputed request hash matches:
  return the recorded response. No network call. No tokens spent.
  The SDK counts a replay hit.
- `LLM_COMPLETED` exists and the hash differs: divergence. The run
  halts. The code, the prompt template, or an upstream step output
  changed under a live run, and continuing would mix two runs.
- `LLM_INTENT` exists with no completion: the crash landed during
  the call or before the outcome commit. The response, if the
  provider produced one, is unrecoverable from the journal. The
  wrapper re-sends the request with the same idempotency key. If
  the provider dedupes on the key, no second charge occurs. If it
  does not, this one in-flight call may be billed twice and may
  return a different response. That is unavoidable once the
  response is lost, and the benchmark counts it separately from
  re-spent tokens, as defined below.
- No intent: the call never started. Send it live.

Determinism does not come from sampling parameters. Temperature 0
does not guarantee the same response twice. Determinism comes from
the recorded response. Once `LLM_COMPLETED` commits, every replay
of the run takes the same branch, calls the same tools with the
same arguments, and derives the same step IDs and idempotency keys
downstream.

Tool calls inside a recorded response execute as tool steps under
the exactly-once protocol, with ordinals from their index in the
response. A crash after the LLM record commits and during a tool
call resumes into the recorded response, then reconciles the tool
step by key. The LLM call is not repeated to get back to the tool.

### Streaming, fixtures, and spend

V1 records the assembled final response. Replay returns it as a
single chunk. Live streaming that yields tokens to agent code
before the full response is journaled breaks the pinning rule
above, so v1 either buffers the stream until completion or does
not offer streaming. Which one is an open question below.

Tests and chaos runs never call a live provider. They replay
recorded responses from fixture files. A fixture is an exported set
of `LLM_INTENT` and `LLM_COMPLETED` records in JSON, scrubbed of
credentials, loaded by a replay transport in the SDK. The demo
agent ships with fixtures for its 20-step research task, so the
full chaos benchmark runs at $0. Any live demo spend needs
approval first and stays under the $5 total cap for the month, per
`relay/SPEC.md`.

## SDK to coordinator API

The SDK talks to the coordinator over gRPC. The sketch below is the
contract for v1. It is a design sketch only. No generated code is
committed with this document.

```proto
syntax = "proto3";

package relay.v1;

service RelayCoordinator {
  // Create a run, or return the existing run for a repeated
  // start idempotency key.
  rpc StartRun(StartRunRequest) returns (StartRunResponse);

  // Acquire or renew ownership of a run. Returns the fencing
  // token the owner must present on every append.
  rpc AcquireRunLease(AcquireRunLeaseRequest)
      returns (AcquireRunLeaseResponse);
  rpc RenewRunLease(RenewRunLeaseRequest)
      returns (RenewRunLeaseResponse);
  rpc ReleaseRunLease(ReleaseRunLeaseRequest)
      returns (ReleaseRunLeaseResponse);

  // Read the journal for replay, in seq order, paginated.
  rpc GetJournal(GetJournalRequest) returns (GetJournalResponse);
  rpc GetRun(GetRunRequest) returns (GetRunResponse);

  // Journal appends. Each returns the stored record and whether
  // the append was deduplicated. Tool and LLM intent appends
  // must commit before the SDK executes anything.
  rpc AppendStepCompleted(AppendStepCompletedRequest)
      returns (AppendResponse);
  rpc AppendStepFailed(AppendStepFailedRequest)
      returns (AppendResponse);
  rpc AppendToolIntent(AppendToolIntentRequest)
      returns (AppendResponse);
  rpc AppendToolOutcome(AppendToolOutcomeRequest)
      returns (AppendResponse);
  rpc AppendLLMIntent(AppendLLMIntentRequest)
      returns (AppendResponse);
  rpc AppendLLMCompleted(AppendLLMCompletedRequest)
      returns (AppendResponse);
  rpc CompleteRun(CompleteRunRequest) returns (AppendResponse);
  rpc FailRun(FailRunRequest) returns (AppendResponse);
  rpc HaltRun(HaltRunRequest) returns (AppendResponse);
}

message Record {
  int32 schema_version = 1;
  string run_id = 2;
  int64 seq = 3;
  string step_id = 4;
  string parent_step_id = 5;
  RecordKind kind = 6;
  int32 attempt = 7;
  string name = 8;
  string input_hash = 9;
  string idempotency_key = 10;
  int64 fencing_token = 11;
  string trace_id = 12;
  string span_id = 13;
  int64 created_at_unix_ms = 14;
  bytes payload_json = 15;
}

enum RecordKind {
  RECORD_KIND_UNSPECIFIED = 0;
  RUN_STARTED = 1;
  STEP_COMPLETED = 2;
  STEP_FAILED = 3;
  TOOL_INTENT = 4;
  TOOL_OUTCOME = 5;
  LLM_INTENT = 6;
  LLM_COMPLETED = 7;
  RUN_COMPLETED = 8;
  RUN_FAILED = 9;
  RUN_HALTED = 10;
}

message StartRunRequest {
  string run_id = 1;
  string start_idempotency_key = 2;
  string agent_name = 3;
  string code_version = 4;
  bytes input_json = 5;
  string trace_id = 6;
}

message StartRunResponse {
  string run_id = 1;
  bool deduplicated = 2;
  RunStatus status = 3;
}

enum RunStatus {
  RUN_STATUS_UNSPECIFIED = 0;
  RUNNING = 1;
  COMPLETED = 2;
  FAILED = 3;
  HALTED = 4;
}

message AcquireRunLeaseRequest {
  string run_id = 1;
  string owner_id = 2;
  int64 lease_duration_ms = 3;
}

message AcquireRunLeaseResponse {
  int64 fencing_token = 1;
  int64 lease_expires_at_unix_ms = 2;
  int64 journal_length = 3;
}

message RenewRunLeaseRequest {
  string run_id = 1;
  string owner_id = 2;
  int64 fencing_token = 3;
  int64 lease_duration_ms = 4;
}

message RenewRunLeaseResponse {
  int64 lease_expires_at_unix_ms = 1;
}

message ReleaseRunLeaseRequest {
  string run_id = 1;
  string owner_id = 2;
  int64 fencing_token = 3;
}

message ReleaseRunLeaseResponse {}

message GetJournalRequest {
  string run_id = 1;
  int64 after_seq = 2;   // exclusive lower bound, -1 for start
  int32 page_size = 3;
}

message GetJournalResponse {
  repeated Record records = 1;
  int64 next_after_seq = 2;
  bool has_more = 3;
}

message GetRunRequest {
  string run_id = 1;
}

message GetRunResponse {
  string run_id = 1;
  RunStatus status = 2;
  int64 journal_length = 3;
  string lease_owner_id = 4;
  int64 fencing_token = 5;
}

// Every append request carries these fields, plus its payload.
// They are spelled out per RPC in the real proto file so each
// request can evolve independently.
message AppendHeader {
  string run_id = 1;
  string step_id = 2;
  string parent_step_id = 3;
  int32 attempt = 4;
  string name = 5;
  string input_hash = 6;
  int64 fencing_token = 7;
  string trace_id = 8;
  string span_id = 9;
}

message AppendStepCompletedRequest {
  AppendHeader header = 1;
  bytes output_json = 2;
}

message AppendStepFailedRequest {
  AppendHeader header = 1;
  string error_type = 2;
  string error_message = 3;
  bool retryable = 4;
}

message AppendToolIntentRequest {
  AppendHeader header = 1;
  string tool_call_id = 2;
  string tool_name = 3;
  string idempotency_key = 4;
  int32 effect_epoch = 5;
  bytes arguments_json = 6;
  ToolIdempotencyMode idempotency_mode = 7;
}

enum ToolIdempotencyMode {
  TOOL_IDEMPOTENCY_MODE_UNSPECIFIED = 0;
  LOOKUP_BY_KEY = 1;
  IDEMPOTENT_EXECUTE = 2;
  TRANSACTIONAL = 3;
  NONE_HALT = 4;
  NONE_AT_LEAST_ONCE = 5;
  NONE_AT_MOST_ONCE = 6;
}

message AppendToolOutcomeRequest {
  AppendHeader header = 1;
  string tool_call_id = 2;
  string idempotency_key = 3;
  ToolOutcomeStatus status = 4;
  bytes result_json = 5;
  string error_type = 6;
  string error_message = 7;
  bool reconciled = 8;
}

enum ToolOutcomeStatus {
  TOOL_OUTCOME_STATUS_UNSPECIFIED = 0;
  SUCCEEDED = 1;
  FAILED_NO_EFFECT = 2;
}

message AppendLLMIntentRequest {
  AppendHeader header = 1;
  string provider = 2;
  string model = 3;
  string request_hash = 4;
  string idempotency_key = 5;
  bytes request_json = 6;
}

message AppendLLMCompletedRequest {
  AppendHeader header = 1;
  string idempotency_key = 2;
  bytes response_json = 3;
  int64 prompt_tokens = 4;
  int64 completion_tokens = 5;
  string provider_request_id = 6;
  int64 latency_ms = 7;
}

message CompleteRunRequest {
  AppendHeader header = 1;
  bytes output_json = 2;
}

message FailRunRequest {
  AppendHeader header = 1;
  string error_type = 2;
  string error_message = 3;
  string last_step_id = 4;
}

message HaltRunRequest {
  AppendHeader header = 1;
  string reason = 2;
  string detail = 3;
}

message AppendResponse {
  Record stored_record = 1;
  bool deduplicated = 2;
}
```

API rules:

- Writes go to the Raft leader. A follower rejects writes with
  `UNAVAILABLE` and a leader hint in the error details, the gRPC
  equivalent of the queue returning `ErrNotLeader` today. There is
  no write forwarding in v1. The SDK follows the hint, or retries
  against its configured node list with backoff when no leader is
  known. Reads for replay, `GetJournal` and `GetRun`, also go to
  the leader in v1. A follower read could miss the last committed
  intent, and resume acting on a stale journal is how a tool gets
  executed twice.
- Append RPCs are safe to retry. The SDK retries an append with
  the identical request after a timeout or a leader change, and
  deduplication in the FSM makes the retry return the stored
  record. The SDK never changes a step ID, key, or hash on retry.
- Error mapping: `FAILED_PRECONDITION` for divergence and stale
  fencing token, `NOT_FOUND` for an unknown run, `UNAVAILABLE` for
  no leader or not leader, `RESOURCE_EXHAUSTED` for a payload over
  the size cap, `INVALID_ARGUMENT` for a malformed record. A
  divergence error halts the run. It is never retried as-is.
- One append is one Raft log entry and one BoltDB transaction on
  apply. There is no batching in v1. If step overhead misses its
  target, batching consecutive pure-step records is the first
  lever, and it must not batch across a tool intent boundary.
- Versioning: the package is `relay.v1`. New fields are additive.
  The record `schema_version` versions the stored format
  separately from the wire format, so old journals stay readable
  after a wire change.
- Auth and TLS are out of v1 scope, matching the queue today,
  which has neither. The coordinator binds to localhost or a
  private compose network in the demo. Nothing in v1 is safe to
  expose on an untrusted network, and the README must say so.

## Metrics and chaos scenarios for the final benchmark

All Relay numbers in this section are targets. The benchmark is the
evidence, and no number enters a README without the script that
reproduces it and the raw results committed beside it.

### Headline benchmark

The demo agent runs a 20-step research task with recorded LLM
responses and ends in a mock email send. The mock email tool
accepts an idempotency key, supports lookup by key, and counts
accepted sends per key. A deduplicated retry does not increment
the count. The cluster is 3 coordinator nodes under Docker Compose.

One chaos run is one full demo run with one fault injected. The
headline set is 1,000 runs. In each run the chaos harness kills the
Raft leader process with SIGKILL at a random step, chosen uniformly
from steps 1 to 20, and at a random crash phase within that step.
The phase matters as much as the step. A kill that always lands
between steps never tests the intent-without-outcome window, which
is the whole protocol. The phases are: before intent append, after
intent commit and before tool execution, after tool effect and
before outcome commit, and after outcome commit. Fault hooks in
the SDK and the mock tool let the harness hit each phase
deterministically once the step and phase are chosen. The random
seed is committed with the results, and the results report how
many runs landed in each phase, so coverage of the narrow windows
is visible instead of assumed.

The SDK process survives the leader kill in the headline set and
resumes the run against the new leader. Killing the SDK process as
well is a separate scenario below.

### Exact metric definitions

| Metric | Definition | Target |
| --- | --- | --- |
| Duplicate side effects | Sum over every `(run, step, tool)` of `max(0, accepted_effects - 1)`, counted by the mock tool per idempotency key. | 0 across 1,000 runs |
| Run completion | Runs that reach `RUN_COMPLETED` with the expected final output, divided by runs started. A run that times out at 60 seconds, halts, or fails counts against completion. No run is excluded after it starts. | 100% |
| Recovery time | Per run, from the harness issuing SIGKILL to the leader, to the first journal append for that run that the new leader commits and acknowledges to the SDK. Reported as p50 and p99 across the 1,000 runs, nearest-rank percentile. Leader election time is reported separately. | p99 under 2 s |
| LLM tokens re-spent | Sum of total tokens of live LLM calls whose step already had a committed `LLM_COMPLETED` record. Replayed calls spend 0 by construction. In-flight calls with intent and no completion are counted separately as `llm_inflight_recalls` with their token total, because that response was lost and a re-send is not a replay failure. | 0 |
| Step overhead | Wall-clock time inside the SDK step wrapper, excluding the user function, tool execution, and LLM call time. It covers serialization, hashing, and journal append RPCs. Measured separately for pure steps (1 append) and side-effect tool steps (2 appends), warm, against the local 3-node cluster, over at least 10,000 steps. Reported as p50 and p99. | p50 under 5 ms |

Secondary metrics, reported but not gated: journal append latency
p50 and p99, reconciliations by mode and result, divergence halts,
run lease expirations and takeovers, LLM replay hits, journal
bytes per run, Raft leader changes per run, and time to complete a
run end to end.

Prometheus metrics from the coordinator and SDK, all prefixed
`relay_`: `relay_runs_started_total`, `relay_runs_completed_total`,
`relay_runs_failed_total`, `relay_runs_halted_total`,
`relay_journal_appends_total` by record kind,
`relay_journal_append_latency_seconds` histogram,
`relay_append_deduplicated_total`,
`relay_reconciliations_total` by mode and result,
`relay_llm_replay_hits_total`, `relay_llm_live_calls_total`,
`relay_llm_tokens_respent_total`, `relay_step_overhead_seconds`
histogram, `relay_run_lease_takeovers_total`, and
`relay_raft_leader_changes_total`. The existing `jobqueue_` metrics
stay as they are. Relay metrics do not rename them.

### Planned bench scripts

Every script lives in `bench/`, writes raw JSON beside itself, and
exits nonzero when a gated target is missed. Results files record
the git SHA, Go and Python versions, machine description, compose
configuration, and the random seed, so a result can be reproduced
or honestly marked as environment-specific.

| Script | What it runs | Raw results |
| --- | --- | --- |
| `bench/chaos_1000.sh` | The headline set. Starts the 3-node compose cluster, the mock tool, and the recorded LLM transport, then drives 1,000 leader-kill runs through `bench/chaos_runner.py`. | `bench/results-chaos-1000.json`, one record per run plus the summary |
| `bench/chaos_runner.py` | One chaos run: pick step and phase from the seed, inject the fault, resume, verify completion, effect counts, and token accounting with the mock tool and the journal. Used by every chaos script. | Per-run JSON records |
| `bench/chaos_scenarios.sh` | The secondary scenarios below, 100 runs each unless noted. | `bench/results-chaos-scenarios.json` |
| `bench/step_overhead.sh` | No-op pure steps and mock tool steps against the local cluster for the overhead distribution. | `bench/results-step-overhead.json` |
| `bench/analyze.py` | Reads raw per-run records and computes the summary table, including nearest-rank percentiles. Used by the scripts above so the percentile definition lives in one place. | Summary printed and embedded in each results file |

The mock tool and fixtures are part of the bench harness:
`bench/mock_tools.py` counts effects per idempotency key and serves
lookup by key, and `bench/recorded_llm/` holds the scrubbed LLM
fixtures for the demo agent. The whole benchmark runs offline at
$0 in provider spend.

### Secondary chaos scenarios

Each scenario asserts 0 duplicate side effects and 100% completion
for its runs, under the same definitions as the headline set, plus
the scenario-specific assertion.

| Scenario | Fault | Runs | Extra assertion |
| --- | --- | --- | --- |
| Kill follower | SIGKILL a follower at a random step | 100 | Leader unchanged, no run stalls |
| Partition one node | toxiproxy cuts one node off in both directions for 10 seconds | 100 | Partitioned node never accepts a write, majority side completes runs, healed node catches up to the full journal |
| Kill SDK process | SIGKILL the SDK mid-run, restart it, resume the same run | 100 | Run lease expires and is taken over, journal appends from the dead owner are rejected by fencing |
| Kill coordinator and SDK | SIGKILL both mid-run, restart both | 100 | Resume from the journal alone, no in-memory state needed |
| Tool timeout after effect | Mock tool applies the effect, then drops the response | 100 | Reconciliation by key finds the effect, no second send |
| Duplicate append retry | Harness replays intent and outcome appends after lost acknowledgements | 100 | Stored record returned with `deduplicated=true`, journal has one record per logical append |
| Stale owner writes | A paused SDK loses its lease, resumes, and tries to append and execute | 100 | Appends rejected by fencing, tool effect still happens once under the shared key |
| Single-node restart | Coordinator restarts on the same BoltDB directory mid-run | 100 | Journal and run state reload intact, resume completes |

The queue chaos tests already cover leader kill, follower kill,
partition at the Raft transport layer, and restart mid-lease for
jobs. The Relay scenarios are not a repeat of those. They assert
agent-level properties, effect counts and token accounting, that
the queue tests cannot see.

## Scope cut plan

The plan is 4 weeks. Week 1 is this design. The journal and
single-node resume come next, then the Python SDK with recorded
LLM calls, then Raft replication of the journal and the chaos
benchmark. `relay/SPEC.md` in go-job-queue sets the cut rule: if single-node resume
is not working by the end of week 3, ship single-node Relay without
Raft.

Working has a testable meaning, checked at the end of week 3. A
single coordinator on one BoltDB journal, the SDK killed mid-run
at each crash phase in the table above, resume completes the run,
the mock tool shows 0 duplicate effects, recorded LLM calls replay
with 0 tokens re-spent, and an automated test proves all of it
without manual steps. If that test does not pass at the checkpoint,
the cut happens that day and the decision is recorded in
`DECISIONS.md`. There is also an earlier checkpoint at the end of
week 2: journal append, replay, and resume of a pure-step run
working end to end. Missing the week 2 checkpoint is the warning
that the week 3 cut is likely, while there is still time to react.

Cut order, first to go first:

1. Raft replication of the journal. Ship one coordinator process
   with the same record format, the same gRPC API, and the same
   SDK. The leader is the only node. Exactly-once protocol, LLM
   replay, fencing, and reconciliation do not change, because
   none of them depend on replication. What is lost is surviving
   node death. The claim becomes surviving process crashes on the
   same disk.
2. The toxiproxy partition scenario and the 3-node compose
   deployment. The chaos benchmark still runs 1,000 runs, killing
   the single coordinator process at a random step and phase
   instead of killing a leader.
3. OpenTelemetry beyond propagating `trace_id` in the journal.
   Full span export across restarts waits.
4. Streaming LLM responses, if they were started. Buffered or
   non-streaming only.
5. Grafana dashboards for Relay metrics. Prometheus counters and
   histograms still ship.

What is never cut: intent before execute, idempotency key
derivation, reconciliation on resume, divergence checks, recorded
LLM replay, the mock-tool effect counting, and bench scripts with
raw results. Those are the project. A Relay without Raft is a
smaller claim, honestly labeled. A Relay without the protocol is
not Relay.

If the cut happens, the README and this document change in the same
PR that makes the cut. Targets that assumed a cluster, recovery
p99 under 2 seconds across a leader election, are restated for
process restart or removed. No README keeps a Raft claim the code
does not back. If single-node resume itself is not working by the
end of week 3, the fallback is narrower still: ship the journal
and replay library with the failing resume test visible and the
status stated plainly, rather than claiming durability that does
not exist.

## Open questions needing Hriday's decision

Each question names the decision, the options, a recommendation,
and what it blocks. Defaults in this document stand until a
decision replaces them.

1. Where does the implementation live. Options: grow Relay inside
   go-job-queue under `relay/`, or build it in the
   relay-agent-runtime repo on the queue foundation, as
   `DECISIONS.md` there currently records. Recommendation: keep
   the design mirrored in both repos, implement the coordinator
   and SDK in relay-agent-runtime, and treat go-job-queue as the
   foundation it builds on. Blocks: week 2 repo layout and module
   paths.
2. Tools without idempotency support. Options: halt for an
   operator by default, re-execute by default, or skip by default.
   Recommendation: halt by default, with explicit per-tool opt-in
   to at-least-once or at-most-once, as designed above. Blocks:
   the exact wording of the exactly-once claim.
3. How much of the LLM request and response to store. Options:
   full request and response in the journal, hash in the journal
   with bodies in blob storage, or hash only. Recommendation:
   full bodies in v1 with SDK redaction hooks and the 256 KiB cap,
   because audit and debugging need the bodies and blob storage
   is new infrastructure. Blocks: journal schema freeze and the
   privacy story in the README.
4. Step input and output types. Options: JSON-serializable values
   only, or a richer serializer. Recommendation: JSON only in v1,
   with a clear error for anything else. Blocks: SDK decorator
   design.
5. Which LLM client surface the SDK wraps first. Options: one
   provider SDK, a raw HTTP wrapper, or a provider-neutral
   interface with one implementation. Recommendation:
   provider-neutral wrapper interface, recorded-fixture transport
   first, one live provider for the demo. Blocks: SDK week 3 work
   and fixture format.
6. Streaming. Options: no streaming in v1, buffered streaming
   that yields after the record commits, or true streaming with
   chunk journaling. Recommendation: buffered or none in v1.
   True streaming complicates the pinning rule for little demo
   value. Blocks: LLM wrapper API.
7. Recovery target and election timing. The queue leader-kill
   sample recovered in 1,916.6 ms in-process with a 1 second
   election timeout, and the Relay target is p99 under 2 seconds
   across 1,000 runs under compose. Options: tune heartbeat and
   election timeouts down and accept more false elections under
   load, keep defaults and restate the target, or measure first
   and decide with data. Recommendation: measure the first
   100-run set with defaults, then tune if p99 is close. Blocks:
   benchmark pass criteria.
8. Run lease duration and heartbeat. Options: 10 second lease with
   3 second heartbeat as sketched, shorter for faster takeover,
   or longer for fewer false takeovers during long tool calls.
   Recommendation: start at 10 and 3, make both configurable, and
   renew from a background thread so a long tool call does not
   lose the lease. Blocks: SDK resume behavior and the stale
   owner scenario.
9. Journal retention and compaction. Options: keep every journal
   forever, delete completed runs after a retention window, or
   compact to a summary record. This depends on real FSM
   snapshots, which do not exist yet. Recommendation: keep
   everything in v1, add snapshot support before any compaction,
   and revisit retention after the benchmark. Blocks: Raft log
   growth story.
10. Demo provider and live spend. The benchmark replays recorded
    responses at $0. A live demo needs one provider and approval
    under the $5 monthly cap. Which provider, and is a live demo
    run wanted at all this month. Blocks: fixture recording for
    the demo agent.
11. Auth, TLS, and exposure. V1 has neither, matching the queue.
    Confirm the demo stays on localhost and the compose network,
    with that limit stated in the README. Blocks: coordinator
    bind defaults.
12. Parallel and async steps in v1. The step ID scheme supports
    branches, but the SDK execution model for parallel branches,
    and whether a branch failure cancels siblings, is undecided.
    Options: sequential only in v1 with IDs reserved for branches,
    or parallel branches from the start. Recommendation:
    sequential in v1. Agent loops are mostly sequential, and
    parallel resume is where deterministic IDs get hard. Blocks:
    SDK decorator design.
