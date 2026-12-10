# Decisions

A log of design decisions for Relay. Newest first.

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
