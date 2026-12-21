#!/bin/sh
# Regenerate Python code from proto/relay/v1/coordinator.proto.
#
# Pinned tool versions. Generated code is committed under
# src/relay/v1; regenerate and commit the result whenever the proto
# changes, with these versions:
#   grpcio-tools 1.65.1 (bundles libprotoc 26.1)
#   protobuf     5.27.2
# Runtime libraries are pinned as ranges in pyproject.toml
# (grpcio >=1.65.1,<1.66; protobuf >=5.27.2,<6), matching the Go
# coordinator's grpc v1.65 line in go.mod.
#
# Install the tools into the active Python environment first:
#   pip install "grpcio-tools==1.65.1" "protobuf==5.27.2"
# Set PYTHON to choose the interpreter.
set -eu

cd "$(dirname "$0")/.."

PYTHON="${PYTHON:-python3}"
"$PYTHON" - <<'PY'
import sys

try:
    import grpc_tools
    import google.protobuf
except ImportError:
    sys.exit(
        "gen-proto-python: grpcio-tools not installed; run "
        'pip install "grpcio-tools==1.65.1" "protobuf==5.27.2"'
    )

import importlib.metadata

tools_version = importlib.metadata.version("grpcio-tools")
if tools_version != "1.65.1":
    print(
        f"gen-proto-python: warning: expected grpcio-tools 1.65.1, "
        f"found {tools_version}",
        file=sys.stderr,
    )
if google.protobuf.__version__ != "5.27.2":
    print(
        "gen-proto-python: warning: expected protobuf 5.27.2, "
        f"found {google.protobuf.__version__}",
        file=sys.stderr,
    )
PY

"$PYTHON" -m grpc_tools.protoc \
  --proto_path=proto \
  --python_out=src \
  --grpc_python_out=src \
  proto/relay/v1/coordinator.proto

echo "gen-proto-python: regenerated src/relay/v1 from proto/relay/v1/coordinator.proto"
