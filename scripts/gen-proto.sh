#!/bin/sh
# Regenerate Go code from proto/relay/v1/coordinator.proto.
#
# Pinned tool versions. Generated code is committed; regenerate and
# commit the result whenever the proto changes, with these versions:
#   protoc             25.1 (libprotoc 25.1)
#   protoc-gen-go      google.golang.org/protobuf/cmd/protoc-gen-go v1.36.1
#   protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.5.1
# Runtime libraries are pinned in go.mod:
#   google.golang.org/grpc v1.65.0
#   google.golang.org/protobuf v1.36.1
#
# protoc must be on PATH (or set PROTOC). The two Go plugins are
# installed at the pinned versions into a temp dir by this script.
set -eu

cd "$(dirname "$0")/.."

PROTOC="${PROTOC:-protoc}"
command -v "$PROTOC" >/dev/null 2>&1 || {
  echo "gen-proto: protoc not found; install protoc 25.1 or set PROTOC" >&2
  exit 1
}
version="$("$PROTOC" --version)"
case "$version" in
  *25.1*) ;;
  *) echo "gen-proto: warning: expected libprotoc 25.1, found: $version" >&2 ;;
esac

GO="${GO:-go}"
bindir="$(mktemp -d)"
trap 'rm -rf "$bindir"' EXIT

GOBIN="$bindir" GOTOOLCHAIN=local "$GO" install \
  google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.1
GOBIN="$bindir" GOTOOLCHAIN=local "$GO" install \
  google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

PATH="$bindir:$PATH" "$PROTOC" \
  --proto_path=proto \
  --go_out=. --go_opt=module=github.com/HridaySainathuni/relay-agent-runtime \
  --go-grpc_out=. --go-grpc_opt=module=github.com/HridaySainathuni/relay-agent-runtime \
  proto/relay/v1/coordinator.proto

echo "gen-proto: regenerated internal/coordinator/relayv1 from proto/relay/v1/coordinator.proto"
