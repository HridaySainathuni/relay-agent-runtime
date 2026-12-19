# Decisions

A log of design decisions for Relay. Newest first.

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
