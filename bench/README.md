# bench

Measurement scripts and raw results for Relay land here.

- `raft-recovery.sh` runs `raft-recovery` (Go): 20 leader-kill
  runs on a 3-node Raft journal cluster. Each run journals a tool
  intent, applies the mock effect, kills the leader before the
  outcome commits, and resumes on the new leader by reconciling
  the idempotency key. Raw per-run results land in
  `results-raft-recovery.json`. Nodes are in-process over TCP
  localhost and the kill is a Raft shutdown, not SIGKILL; the
  headline 1,000-run chaos benchmark is a later milestone.

- `chaos.sh` runs `chaos` (Go): 50 full 20-step demo runs on a
  3-node Raft journal cluster, leader killed at a seeded random
  step (seed 20261224: 36 after a step commit, 14 after the email
  effect before its outcome commits), resumed on the new leader.
  Raw per-run results land in `results-chaos-50.json`: 0 duplicate
  effects, 100% completion, 0 tokens re-spent, recovery p50
  1698.8 ms p99 2736.6 ms. In-process nodes and a Raft shutdown
  kill, not SIGKILL under Compose; the 1,000-run headline set is
  still a target, not a result.

Rule: every number in the README or DESIGN.md names the script in
this folder that reproduces it and the raw result file it came from.
Targets are labelled as targets until a script produces a result.
