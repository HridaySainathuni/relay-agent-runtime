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

Rule: every number in the README or DESIGN.md names the script in
this folder that reproduces it and the raw result file it came from.
Targets are labelled as targets until a script produces a result.
