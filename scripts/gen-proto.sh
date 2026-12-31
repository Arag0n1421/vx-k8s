#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROTO_ROOT="${REPO_ROOT}/third_party/virtax-proto"
OUT_DIR="${REPO_ROOT}/api/gen"
MODULE="github.com/Arag0n1421/vx-k8s/api/gen"

# Require protoc, protoc-gen-go, protoc-gen-go-grpc on PATH.
for tool in protoc protoc-gen-go protoc-gen-go-grpc; do
  if ! command -v "${tool}" >/dev/null 2>&1; then
    echo "error: ${tool} not found on PATH (source .toolchain-env.sh first)" >&2
    exit 1
  fi
done

rm -rf "${OUT_DIR}"
mkdir -p "${OUT_DIR}"

# Proto import include roots matching upstream boxd-sh/virtax layout (v0.1.19).
INCLUDE_FLAGS=(
  "-I${PROTO_ROOT}/control/api/proto"
  "-I${PROTO_ROOT}/machine/proto"
  "-I${PROTO_ROOT}/cluster/proto"
  "-I${PROTO_ROOT}/guest/init/proto"
)

# Map every upstream .proto file to an idiomatic Go package path without
# modifying upstream Apache-2.0 .proto files (none of them carry option go_package).
MAP_FLAGS=()
PROTO_FILES=()

add_proto() {
  local rel_import="$1"
  local full_path="$2"
  local go_pkg="$3"
  MAP_FLAGS+=("--go_opt=M${rel_import}=${go_pkg}")
  MAP_FLAGS+=("--go-grpc_opt=M${rel_import}=${go_pkg}")
  PROTO_FILES+=("${full_path}")
}

# virtax/not_given.proto -> api/gen/virtax/common (avoids package name collision with subpackages)
add_proto "virtax/not_given.proto" "${PROTO_ROOT}/machine/proto/virtax/not_given.proto" "${MODULE}/virtax/common;virtaxcommon"

# virtax/machine/*.proto -> api/gen/virtax/machine
for f in "${PROTO_ROOT}"/machine/proto/virtax/machine/*.proto; do
  base="$(basename "${f}")"
  add_proto "virtax/machine/${base}" "${f}" "${MODULE}/virtax/machine;machinepb"
done

# virtax/cluster/*.proto -> api/gen/virtax/cluster
for f in "${PROTO_ROOT}"/cluster/proto/virtax/cluster/*.proto; do
  base="$(basename "${f}")"
  add_proto "virtax/cluster/${base}" "${f}" "${MODULE}/virtax/cluster;clusterpb"
done

# virtax/init/*.proto -> api/gen/virtax/init
for f in "${PROTO_ROOT}"/guest/init/proto/virtax/init/*.proto; do
  base="$(basename "${f}")"
  add_proto "virtax/init/${base}" "${f}" "${MODULE}/virtax/init;initpb"
done

# virtax/control/*.proto -> each service gets its own package matching proto package virtax.control.<svc>
for f in "${PROTO_ROOT}"/control/api/proto/virtax/control/*.proto; do
  base="$(basename "${f}")"
  stem="${base%.proto}"
  # Strip underscores for Go package alias (e.g. host_service -> hostservicepb)
  alias="${stem//_/}pb"
  pkg_dir="${stem}"
  add_proto "virtax/control/${base}" "${f}" "${MODULE}/virtax/control/${pkg_dir};${alias}"
done

# Generate Go protobuf and gRPC stubs.
# Note on upstream Virtax v0.1.19 RPC/message naming:
#   - control/cluster.proto: rpc Totals(TotalsRequest) returns (.virtax.control.cluster.Totals)
#   - control/fs.proto:      rpc Read(ReadRequest) returns (stream .virtax.control.fs.Read)
# Both are already fully qualified upstream; using explicit M<proto>=<go_pkg>
# with module=<MODULE> keeps the generated layout deterministic and leaves
# upstream .proto files completely untouched.
protoc \
  "${INCLUDE_FLAGS[@]}" \
  "${MAP_FLAGS[@]}" \
  --go_out="${OUT_DIR}" \
  --go_opt=module="${MODULE}" \
  --go-grpc_out="${OUT_DIR}" \
  --go-grpc_opt=module="${MODULE}" \
  "${PROTO_FILES[@]}"

echo "Generated Go protobuf and gRPC stubs into ${OUT_DIR} (${#PROTO_FILES[@]} proto files)."
