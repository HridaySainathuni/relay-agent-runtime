#!/bin/sh
# Leader-kill recovery bench: 20 runs on a 3-node Raft journal
# cluster, raw JSON to bench/results-raft-recovery.json.
# See bench/raft-recovery/main.go for definitions and limits.
set -eu
cd "$(dirname "$0")/.."
GO="${GO:-go}"
"$GO" run ./bench/raft-recovery \
  -runs "${RUNS:-20}" \
  -git-sha "$(git rev-parse HEAD)" \
  -out bench/results-raft-recovery.json
