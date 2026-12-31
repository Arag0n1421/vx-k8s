#!/usr/bin/env bash
set -euo pipefail

# Cross-compile static vx-k8s binaries into dist/ and emit sha256sums.txt.
# Target Virtax runtime hosts: x86-64 Linux 6.17+ (GCC-built kernel).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
TOOLCHAIN_ENV="${TOOLCHAIN_ENV:-${ROOT_DIR}/../.toolchain-env.sh}"

if [[ -f "$TOOLCHAIN_ENV" ]]; then
  # shellcheck disable=SC1090
  source "$TOOLCHAIN_ENV"
fi

DIST_DIR="$ROOT_DIR/dist"
VERSION="${VERSION:-v0.1.0}"
LDFLAGS="-s -w -X main.version=${VERSION}"

rm -rf "$DIST_DIR"
mkdir -p "$DIST_DIR"

cd "$ROOT_DIR"

build_bin() {
  local goos="$1"
  local goarch="$2"
  local pkg="$3"
  local out="$4"
  echo "Building ${out} (${goos}/${goarch}, CGO_ENABLED=0)..."
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" \
    go build -trimpath -ldflags "$LDFLAGS" -o "$DIST_DIR/$out" "$pkg"
}

build_bin linux amd64 ./cmd/vx-kubelet   vx-kubelet-linux-amd64
build_bin linux amd64 ./cmd/vx-nodepool  vx-nodepool-linux-amd64
build_bin linux amd64 ./cmd/vx-k8s-guest vx-k8s-guest-linux-amd64
build_bin linux amd64 ./cmd/vx-k8s-ctl   vx-k8s-ctl-linux-amd64

# Operator CLI for Apple Silicon macOS hosts.
build_bin darwin arm64 ./cmd/vx-k8s-ctl  vx-k8s-ctl-darwin-arm64

(
  cd "$DIST_DIR"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum vx-* > sha256sums.txt
  else
    shasum -a 256 vx-* > sha256sums.txt
  fi
)

echo "Built artifacts in $DIST_DIR:"
ls -lh "$DIST_DIR"
