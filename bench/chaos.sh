#!/bin/sh
# Chaos leader-kill bench: 200 full demo runs on a 3-node Raft
# journal cluster, leader killed at a seeded random step, raw JSON
# to bench/results-chaos-200.json. See bench/chaos/main.go for the
# kill-point distribution, metric definitions, and honest limits.
# Recorded LLM responses and a mock email tool: provider spend $0.
set -eu
cd "$(dirname "$0")/.."
GO="${GO:-go}"
"$GO" run ./bench/chaos \
  -runs "${RUNS:-200}" \
  -seed "${SEED:-20261224}" \
  -git-sha "$(git rev-parse HEAD)" \
  -out bench/results-chaos-200.json
