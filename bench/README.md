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

- `chaos.sh` runs `chaos` (Go): 200 full 20-step demo runs on a
  3-node Raft journal cluster, leader killed at a seeded random
  step (seed 20261224: 145 after a step commit, all 20 steps hit,
  55 after the email effect before its outcome commits), resumed
  on the new leader. Raw per-run results land in
  `results-chaos-200.json`: 0 duplicate effects, 100% completion,
  0 tokens re-spent, recovery p50 1680.0 ms p99 2828.9 ms.
  In-process nodes and a Raft shutdown kill, not SIGKILL under
  Compose; this is 200 of the 1,000-run headline set and none of
  its 200+ real-kill runs. The earlier 50-run set with the same
  seed is kept in `results-chaos-50.json`; its kill points are
  the first 50 of the 200.

Rule: every number in the README or DESIGN.md names the script in
this folder that reproduces it and the raw result file it came from.
Targets are labelled as targets until a script produces a result.
