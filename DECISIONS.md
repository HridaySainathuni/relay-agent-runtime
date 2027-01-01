# Decisions

A log of design decisions for Relay. Newest first.

## 2027-01-01: Docker Compose 3-node cluster shape

- Choice: `docker-compose.yml` runs three coordinator services
  (`node1`, `node2`, `node3`) from one multi-stage `Dockerfile`
  (static Go binary on Alpine, non-root user), each with the same
  static peer list, its own named volume at `/data` for the Raft
  log and journal, gRPC and `/metrics` published on 127.0.0.1
  only (50051-50053 and 9091-9093), and the Raft port 7000 kept
  on the Compose network. Same shape as go-job-queue's Compose
  cluster, adapted to the coordinator's flags: containers bind
  `0.0.0.0` inside the network while the host side stays
  localhost, because there is no auth or TLS in v1.
- No restart policy, deliberately: `docker compose kill <leader>`
  (SIGKILL) must leave the node dead until it is started again on
  its volume, so the leader-kill demo and the planned SIGKILL
  chaos runs observe a real election instead of an instant
  restart. The healthcheck probes `/metrics`; healthy means the
  process serves HTTP, not that it leads.
- Tracing environment passes through per node with
  `OTEL_SERVICE_NAME=relay-coordinator-node<N>`. The
  `OTEL_TRACES_EXPORTER` default stays empty, not `none`, because
  an explicit `none` would override the endpoint-alone-selects-otlp
  rule in `internal/tracing`; a test pins that.
- Verification: `deploy/validate-compose.sh` structural checks
  plus `docker compose config -q` when Docker exists, and
  `deploy/compose_test.go` pinning peers, ports, volumes, and env
  in CI. Docker is unavailable in the development VM, so the
  cluster has not run end to end under Compose; instead the same
  flags ran as three local OS processes (leader write, follower
  UNAVAILABLE with hint, SIGKILL the leader, new leader elected,
  killed node rejoined on its data directory, `/metrics` on all
  three). The 200+ SIGKILL chaos runs and toxiproxy partitions
  remain open; no Compose number is claimed.

## 2026-12-28: Chaos bench scaled to 200 runs, same seed

- Choice: `bench/chaos.sh` now defaults to 200 runs (was 50) with
  the same seed 20261224, so the first 50 kill points match the
  committed 50-run set exactly and the new set extends it.
  Raw results in `bench/results-chaos-200.json`: 0 duplicate
  effects, 100% completion, 0 tokens re-spent, 55 email-window
  kills all reconciled, recovery p50 1680.0 ms p99 2828.9 ms.
- Limits: still in-process nodes and a Raft shutdown kill, not
  SIGKILL of a real process. This is 200 of the 1,000 headline
  runs and none of the 200+ real-kill runs. Recovery p99 still
  misses the 2 second target at the default 1 second election
  timeout; tuning is still open. Recorded responses only,
  spend $0.

## 2026-12-26: Demo runner spans for direct-store runs

- Choice: the demo runner emits its own spans under the
  coordinator's identity rules (`DeriveTraceID`, `RootSpanID`,
  `RunContext` in `internal/tracing`), because it talks to a
  journal store directly and coordinator append spans never see
  it. One `relay.run.lifetime` segment per process lifetime,
  `relay.step` per step, `relay.llm` / `relay.tool` child spans,
  replays marked `relay.replay=true` with no execution behind
  them, reconciliation marked `relay.reconciled`. The root span
  ID is persisted on RUN_STARTED (`StartRunRequest.SpanID`, new;
  old records lack it). `relay-demo -trace-stdout` wires a
  synchronous stdout exporter through `tracing.NewProvider`; a
  nil provider still journals and returns the trace ID.
- Limits: the chaos harness passes no provider, so it emits no
  spans yet. A real process death loses the unended lifetime
  segment. Python SDK spans are still open. Recorded responses
  only, spend $0.

## 2026-12-26: OpenTelemetry trace per run from journal appends

- Choice: the coordinator emits spans from the journal appends it
  observes (`internal/tracing`), instead of SDK-side span creation.
  The trace ID persists in `RUN_STARTED` (client-supplied when
  valid, otherwise SHA-256-derived from the run ID) and later
  appends read it back from the journal, so a resumed run joins its
  original trace after any restart. The root span ID is derived
  from the run ID via a custom ID generator, so children parent to
  the same root across lifetimes.
- Span shape: `relay.run` marker at start, `relay.step` per step
  record, `relay.tool` and `relay.llm` from intent to outcome, an
  outcome with no open intent marked `relay.resumed`,
  `relay.run.terminal` at the end. Deduplicated retries emit
  nothing. Arguments, results, and responses are never attributes.
- Exporter config follows OTel env conventions:
  `OTEL_TRACES_EXPORTER` none/stdout/otlp (default none, endpoint
  alone selects otlp), `OTEL_EXPORTER_OTLP_ENDPOINT`,
  `OTEL_SERVICE_NAME`. Always-sample: a run trace with holes is
  worse than export cost at this span volume. Pinned
  go.opentelemetry.io/otel v1.34.0, the line that builds on the
  repo Go 1.23 floor.
- Limits: direct-store work (demo, chaos harness) emits no spans;
  an intent span open at process death is not exported, covered by
  the resumed outcome span; no SDK-side spans yet.

## 2026-12-24: Prometheus metrics shape

- Choice: `internal/metrics` holds a private Prometheus registry
  (client_golang v1.21.0, the version go-job-queue uses) and the
  coordinator records into it, because the coordinator is the one
  layer every run, step, lease grant, and append passes through in
  both single-node and Raft mode. `relay-coordinator` serves the
  exposition at `/metrics` on `-metrics-addr` (default
  127.0.0.1:9090, empty disables). Metric names follow DESIGN.md
  where it names them (`relay_runs_*`, `relay_journal_appends_total`
  by kind, append latency histogram, `relay_append_deduplicated_total`,
  `relay_reconciliations_total`, `relay_run_lease_takeovers_total`);
  `relay_steps_total{outcome}`, `relay_run_resumes_total`, and
  `relay_duplicate_side_effects_prevented_total{mechanism}` cover
  the rest of this slice. Every label value is initialised to zero
  so the exposition is complete before the first event.
- Definitions: a resume is a lease grant on a run whose journal
  already holds more than RUN_STARTED. A duplicate side effect
  prevented is a protocol event that stopped a second execution
  path (deduplicated tool intent or outcome append, or a
  reconciled outcome), not proof an effect would have duplicated;
  the chaos bench effect count stays that proof.
  `relay_resume_recovery_seconds` runs from the resume lease grant
  to the first committed append after it. It excludes failure
  detection and election, so it is not DESIGN.md's headline
  recovery time and is not named as if it were.
- Limits: work that talks to a journal store directly (demo
  runner, chaos harness) is not counted. Counters reset on
  coordinator restart. SDK-side metrics (LLM replay hits, tokens
  re-spent, step overhead) and Raft leader changes are not
  exported yet; OpenTelemetry trace per run is still the open
  Week 3 mentor item.

## 2026-12-24: Chaos harness shape (50-run start of the headline set)

- Choice: `bench/chaos` runs the full 20-step demo agent against
  a 3-node Raft journal cluster in-process, kills the leader at a
  seeded random step, and resumes the same run on the new leader.
  The demo runner now takes a `demo.Store` interface, so the
  identical agent code runs on the single-node journal and on a
  Raft node. Kill points: 3/4 after a uniformly chosen step
  commits, 1/4 after the email effect and before TOOL_OUTCOME
  commits, so the reconciliation window is covered by
  construction and the phase counts are reported (seed 20261224:
  36 and 14 of 50). Metrics follow DESIGN.md's exact definitions,
  including tokens re-spent split from in-flight re-calls.
- Measured, 50 runs (`bench/results-chaos-50.json`): 0 duplicate
  effects, 100% completion, 0 tokens re-spent, recovery p50
  1698.8 ms and p99 2736.6 ms. The p99 misses the 2 second
  target; election at the default 1 second timeout dominates
  (p99 2725.9 ms), so election timeout tuning is the lever, not
  journal work. The target stays labelled a target.
- Tradeoff accepted: in-process nodes, Raft shutdown instead of
  SIGKILL, and the agent stops at the kill point instead of
  surviving it and retrying against the new leader. Those are
  the Compose headline-set properties, still open with the
  1,000-run set. Recorded responses and the mock tool keep spend
  at $0.

## 2026-12-23: Raft-replicated journal shape (Week 3 slice)

- Choice: `internal/raftjournal` replicates the journal through
  hashicorp/raft v1.7.3 and raft-boltdb v2.3.1, the versions
  go-job-queue already uses. Journal appends and run lease
  operations are Raft log commands applied by the FSM to the same
  BoltDB journal store the single-node coordinator uses, behind a
  `coordinator.JournalStore` interface both stores implement. One
  append is one log entry, no batching, per DESIGN.md.
- Determinism: every log command carries the proposer's timestamp
  and the FSM applies it with the journal store's explicit-time
  methods, so replicas stamp records and lease expiries
  identically. Writes and replay reads go to the leader only; a
  follower returns `journal.NotLeaderError` with the leader hint,
  which the coordinator maps to UNAVAILABLE. Leader reads run
  VerifyLeader plus a Raft barrier, so a freshly elected leader
  cannot answer a resume read before applying the previous term's
  committed intent. The barrier costs one log entry per read;
  correctness wins in v1.
- Replay safety: hashicorp/raft replays the log to the FSM when a
  node restarts without a snapshot. Appends deduplicate, but a
  lease grant increments the fencing token, so replay corrupted
  fencing until the applied log index was recorded in the journal
  database in the same BoltDB transaction as each operation
  (`journal.Store.ApplyOperationOnce`). Deterministic operation
  errors mark the index applied too, so a failed acquire cannot
  flip into a grant when replayed against later state.
- Snapshot: the FSM snapshot is a consistent copy of the journal
  BoltDB file, captured at snapshot time and held in memory until
  Persist. That is the real snapshot DESIGN.md requires before
  claiming lagging-node catch-up or log compaction; a test forces
  compaction while a follower is down and the follower catches up
  by snapshot restore. Holding the copy in memory is the v1
  tradeoff.
- Cluster shape: static peer list, every member started with the
  same list, a fresh member bootstraps with it and a restarting
  member resumes from disk. Same shape as go-job-queue's Compose
  cluster. No dynamic membership, auth, or TLS in v1.
- Bench: `bench/raft-recovery.sh`, 20 leader-kill runs, raw JSON
  in `bench/results-raft-recovery.json`. Recovery p50 1713.0 ms,
  p99 1987.9 ms, 0 duplicate effects, 100% completion. Nodes are
  in-process over TCP localhost and the kill is a Raft shutdown,
  not SIGKILL, so this is not the headline chaos benchmark.
  Election dominates recovery at the default 1 second election
  timeout; tuning it is an open question below.
- Not in this slice: OpenTelemetry trace per run (the other Week 3
  mentor item), Docker Compose cluster, toxiproxy partitions,
  Prometheus metrics, and the 1,000-run chaos benchmark.

## 2026-12-22: Milestone 2 merged early, numbering left open

- What happened: mentor feedback on issue #2 asked for a
  `milestone-2-journal` to `main` PR and a Python process-kill
  resume test, both due Dec 23. PR #6 opened Dec 21 with the
  SIGKILL test (`tests/python/test_process_kill.py`, commit
  ab172c0) and merged to `main` the same day, closing issue #3.
  That PR also carried the demo agent (PR #4), the gRPC
  coordinator skeleton (PR #5), and the Python SDK, so work the
  README lists as Milestone 3 is already on `main`.
- Choice: keep the original milestone numbering in the README
  and label each milestone done or not done, instead of
  renumbering without a decision. Raft replication of the
  journal is next; the coordinator is still single-node, with
  no auth, TLS, OpenTelemetry trace, or chaos benchmark yet,
  and the README numbers remain targets, not results.

## 2026-12-20: Python SDK shape (decorators, journal clients, recorded LLM)

- Choice: the SDK is a src-layout package (`src/relay`, import name
  `relay`, distribution `relay-agent-runtime`) with no core
  dependencies. `@step` journals pure steps after execution and
  replays recorded outputs on resume; `@tool(side_effect=True)`
  journals intent before execution, injects the derived
  idempotency key, and reconciles a pending intent by the declared
  mode (lookup, idempotent execute, transactional, or an explicit
  no-support policy; omitting the lookup callable is a decoration
  error, never a silent downgrade). Step IDs are deterministic
  ordinals with nesting (`run:0`, `run:0.1`); inputs are bound
  argument dicts, hashed over canonical JSON that matches Go's
  escaping so Python and coordinator hashes agree.
- Journal interface: one method per `relay.v1` RPC.
  `GrpcJournalClient` is the real network path to the coordinator,
  with generated stubs committed in `src/relay/v1` and pinned
  tooling in `scripts/gen-proto-python.sh` (grpcio-tools 1.65.1,
  protobuf 5.27.2; runtime ranges in pyproject.toml). Transient
  RPC failures retry the identical request; divergence and stale
  fencing never retry. `LocalJournalClient` implements the same
  semantics against a local JSON file (atomic replace, fsync,
  advisory lock) for offline tests and embedded use. It is not a
  network stub, does not replicate, and is not file-compatible
  with the coordinator's BoltDB journal.
- Recorded LLM: provider-neutral callable interface
  (`client(request, *, idempotency_key)` returning a JSON dict).
  Full request and response are journaled in v1, with an optional
  redaction hook applied before hashing and storage; credentials
  are never part of the request. A completed call replays with
  zero provider calls; a pending intent re-sends under the same
  key. No streaming in v1.
- Failure semantics: only `DefinitiveToolFailure` journals
  `failed_no_effect` and increments the effect epoch on the next
  attempt. Any other tool exception is an unknown outcome: no
  outcome record, run halted for reconciliation. `SimulatedCrash`
  (a `BaseException`) models process death in tests: no terminal
  record, no lease release. Lease heartbeat renews at one third
  of the lease duration from a background thread; `owner_id`
  defaults to the agent name and should be a stable worker
  identity so a crashed incarnation can be fenced on resume.
- Tradeoff accepted: sequential execution only (no async or
  parallel branches), JSON values only, no provider SDK wrapper
  yet. Milestone numbering is still open from the gRPC slice:
  this SDK landed on `milestone-2-journal` while the README lists
  the Python SDK as Milestone 3.

## 2026-12-19: gRPC coordinator skeleton (proto, generated code, health)

- Choice: the DESIGN.md API sketch moves verbatim into
  `proto/relay/v1/coordinator.proto` (package `relay.v1`), and the
  generated Go code is committed under
  `internal/coordinator/relayv1`. Tooling is pinned in
  `scripts/gen-proto.sh`: protoc 25.1, protoc-gen-go v1.36.1,
  protoc-gen-go-grpc v1.5.1; runtime libraries are pinned in go.mod
  (grpc v1.65.0, protobuf v1.36.1), the newest pair that builds on
  Go 1.23. Regenerate with the script, never edit generated files.
- Health is the standard `grpc.health.v1.Health` service registered
  beside the coordinator, not a new RPC in the proto, so load
  balancers and `grpc_health_probe` work without Relay-specific code.
- Payload mapping: each append RPC builds the journal payload JSON
  server-side (`output`, `arguments`, `result`, `response`, plus the
  fields the journal reads back: tool outcome `status` and intent
  `effect_epoch`), matching the shapes `internal/demo` already
  journals. `header.input_hash` defaults to the hash of the intent
  arguments (or `request_hash` for LLM intents) when the caller
  leaves it empty, so divergence checks always have a hash to pin.
- Error mapping follows DESIGN.md: divergence and stale fencing
  token are `FAILED_PRECONDITION`, unknown run `NOT_FOUND`, payload
  over the 256 KiB cap `RESOURCE_EXHAUSTED`, malformed record
  `INVALID_ARGUMENT`. `UNAVAILABLE` with a leader hint arrives with
  Raft; this skeleton writes to the local journal directly.
- Lease and page defaults: zero `lease_duration_ms` means 30s, the
  cap is 10 minutes; zero `page_size` means 100, clamped to 1000.
- Tradeoff accepted: no auth, no TLS, single node. The coordinator
  binds localhost by default and the README says not to expose it.

## 2026-12-18: Demo agent shape (Milestone 2, demo slice)

- Choice: the 20-step demo agent lives in `internal/demo` as a Go
  program over `internal/journal`, not as Python SDK code. The SDK
  is Milestone 3; this slice proves single-node resume and the
  exactly-once protocol against the real journal first.
- Recorded LLM: responses are an embedded JSON fixture keyed by
  step name (`internal/demo/fixtures/recorded_llm.json`). The
  request is still hashed and journaled in `LLM_INTENT`, so
  divergence checks behave as they would live. Spend is $0; the
  $5 cap is untouched and there is no live provider client.
- Mock email: state is a JSON outbox file outside the journal,
  keyed by idempotency key, with authoritative lookup. That is the
  supported exactly-once case from DESIGN.md: a crash after the
  send and before `TOOL_OUTCOME` reconciles by lookup instead of
  resending.
- Lease owner is constant across process lifetimes, so a resume
  re-acquires immediately and fences the crashed incarnation with
  a higher token instead of waiting out the lease.
- Tradeoff accepted: step outputs chain through the previous
  step's output only, and pure-step mock sources are labeled mock
  in their text. The demo proves the protocol, not research
  quality.

## 2026-12-18: Journal store shape (Milestone 2, slice 1)

- Choice: the journal store is `internal/journal`, backed directly
  by `go.etcd.io/bbolt` v1.4.0 (the version go-job-queue already
  uses), with the four buckets from DESIGN.md: runs, journal,
  steps, idempotency. Payloads are canonical JSON, canonicalized by
  the store on append, capped at 256 KiB.
- Deduplication: a repeated append of the same logical record
  returns the stored record with `Deduplicated` set and writes
  nothing. A conflicting second outcome is rejected; first writer
  wins. A new intent under a fresh key is accepted only after a
  `failed_no_effect` outcome, which is the effect-epoch increment
  path from DESIGN.md.
- Fencing: appends must carry the run's current fencing token.
  Before any lease grant the token is 0. After a release, appends
  are rejected until a new grant, so a zombie owner cannot write
  in the gap.
- Tradeoff accepted: lease expiry does not by itself fence the old
  owner; only a takeover with a higher token does. That matches
  DESIGN.md, where fencing protects the journal and the idempotency
  key stops duplicate effects.

## 2026-12-09: Separate repo, built on go-job-queue

- Choice: Relay lives in its own repo and reuses the go-job-queue
  Raft and BoltDB foundation rather than growing inside that repo.
- Why: the queue is a finished portfolio piece with its own story.
  Relay is a different product surface (SDK plus coordinator) and
  needs its own design doc, benchmarks, and release history.
- Tradeoff accepted: cross-repo dependency management. The journal
  store starts as a local package and only becomes a shared module
  if the interface stabilizes.

## 2026-12-09: Recorded LLM responses in tests and chaos runs

- Choice: tests and chaos benchmarks replay recorded LLM responses.
- Why: deterministic, free, and fast. Live-model runs are for the
  demo only, capped at $5 total this month with approval before spending.

## Implementation repo (Dec 16, 2026)
Relay implementation code lives in relay-agent-runtime. go-job-queue stays the queue library Relay builds on, and relay/SPEC.md there remains the spec source of truth. Decided by Hriday, answering open question 1 in the design doc.
