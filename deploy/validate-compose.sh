#!/bin/sh
# Validate the Docker Compose cluster wiring without starting it.
#
# Checks that docker-compose.yml and the Dockerfile agree with each
# other and with the coordinator's flags: the three node services,
# their shared peer list, per-node identity and data volumes,
# localhost-only published gRPC and metrics ports, the unpublished
# Raft port, and the metrics/tracing environment. When Docker is
# available it also runs `docker compose config -q`, which is the
# authoritative Compose syntax check. Without Docker the structural
# checks still run and the script says the Docker check was skipped;
# a pass here is not proof the cluster runs end to end.
#
# Usage: sh deploy/validate-compose.sh
set -eu
cd "$(dirname "$0")/.."

python3 - <<'PY'
import pathlib
import re
import sys

root = pathlib.Path(".")
failures = []

def check(cond, message):
    print(("ok   " if cond else "FAIL ") + message)
    if not cond:
        failures.append(message)

def read(path):
    p = root / path
    check(p.is_file(), f"{path} exists")
    return p.read_text() if p.is_file() else ""

compose = read("docker-compose.yml")
dockerfile = read("Dockerfile")
read(".dockerignore")

nodes = ["node1", "node2", "node3"]
for svc in nodes:
    check(re.search(rf"^  {svc}:$", compose, re.M) is not None,
          f"compose defines service {svc}")

peers = "node1=node1:7000,node2=node2:7000,node3=node3:7000"
check(peers in compose, "compose peer list names all three nodes on port 7000")
check(compose.count("*peers") == 3, "every node is started with the shared peer list")
for i, node in enumerate(nodes, start=1):
    check(f'"-node-id", "{node}"' in compose, f"{node} runs with its own -node-id")
    check(f'"-raft-addr", "{node}:7000"' in compose,
          f"{node} raft address matches the peer list")
    check(f'"127.0.0.1:{50050 + i}:50051"' in compose,
          f"{node} gRPC published on localhost port {50050 + i}")
    check(f'"127.0.0.1:{9090 + i}:9090"' in compose,
          f"{node} metrics published on localhost port {9090 + i}")
    check(f"{node}-data:/data" in compose, f"{node} has a named data volume")
    check(re.search(rf"^  {node}-data:$", compose, re.M) is not None,
          f"volume {node}-data is declared")
    check(f'OTEL_SERVICE_NAME: "relay-coordinator-{node}"' in compose,
          f"{node} tracing service name is per-node")

check('"-addr", "0.0.0.0:50051"' in compose,
      "coordinators bind gRPC on all container interfaces")
check('"-metrics-addr", "0.0.0.0:9090"' in compose,
      "coordinators serve /metrics on all container interfaces")
check('"-raft-data", "/data"' in compose,
      "raft data lives on the named volume mount")
check(not re.search(r'"(?:[^"]*:[0-9]+|7000):7000"', compose),
      "raft port 7000 is not published to the host")
check("restart:" not in compose,
      "no restart policy, so a killed leader stays dead until restarted")
check("http://localhost:9090/metrics" in compose,
      "healthcheck probes /metrics")
check(compose.count("OTEL_TRACES_EXPORTER") >= 3
      and compose.count("OTEL_EXPORTER_OTLP_ENDPOINT") >= 3,
      "tracing environment passes through to every node")
# An explicit exporter default of "none" would override the
# endpoint-alone-selects-otlp rule in internal/tracing.
check("${OTEL_TRACES_EXPORTER:-none}" not in compose,
      "tracing exporter default stays empty so an endpoint alone selects otlp")

check("./cmd/relay-coordinator" in dockerfile,
      "Dockerfile builds cmd/relay-coordinator")
check("CGO_ENABLED=0" in dockerfile, "Dockerfile builds a static binary")
check("USER relay" in dockerfile, "Dockerfile runs as a non-root user")
check('VOLUME ["/data"]' in dockerfile, "Dockerfile declares the /data volume")
check("EXPOSE 50051 7000 9090" in dockerfile,
      "Dockerfile exposes gRPC, raft, and metrics ports")

if failures:
    print(f"\n{len(failures)} check(s) failed")
    sys.exit(1)
print("\nstructural checks passed")
PY

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    docker compose config -q
    echo "ok   docker compose config -q"
else
    echo "skip docker compose config -q (docker not available here)"
fi
