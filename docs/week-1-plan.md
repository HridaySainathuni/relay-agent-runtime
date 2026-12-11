# Week 1 plan, due Wed Dec 16, 2026

Rules: small PRs with tests. Every README number reproducible by a
script in bench/ with raw results committed. Recorded/replayed LLM
responses in tests. No paid API spend without approval; cap $5
total this month.

1. go-job-queue load test: sustained enqueue/dequeue throughput and
   p50/p99 latency at 3 concurrency levels, bench/ script and raw
   results, README results table.
2. go-job-queue chaos tests: kill leader, kill follower, partition
   one node, restart mid-lease. Each asserts no job lost, none
   completed twice, with measured recovery time.
3. go-job-queue DESIGN.md: architecture, Raft usage, lease/retry
   semantics, failure modes tested, known limitations.
4. Relay DESIGN.md, no implementation: journal record format and
   deterministic step IDs, exactly-once protocol including the
   crash between intent and outcome, LLM record/replay, gRPC
   service definitions, exact benchmark metrics and chaos
   scenarios, week-3 scope cut plan.

Deliverables: PRs opened, chaos pass/fail per scenario, bugs found
in the queue, open design questions needing a decision.
