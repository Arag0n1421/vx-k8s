#!/usr/bin/env bash
set -euo pipefail

# Reproducible benchmark and host-preflight harness wrapping `vx-k8s-ctl`.
# Target production host: x86-64 Linux 6.17+ (GCC-built kernel) ONLY.
#
# Usage:
#   ./benchmarks/run-bench.sh [--simulated|--bare-metal] [--pods 50] [--templates 5] [--target ADDR] [--output results.json]

MODE="auto"
PODS=50
TEMPLATES=5
TARGET=""
OUT_FILE="benchmark-results.json"
INSECURE_FLAG=""
CA_CERT="${VIRTAX_CA_CERT:-}"
TLS_SERVER_NAME="${VIRTAX_TLS_SERVER_NAME:-}"
NETWORK_ID="${VX_NETWORK_ID:-}"
BENCH_IMAGE="${VX_BENCH_IMAGE:-}"
FORMAT="json"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --simulated) MODE="simulated"; shift ;;
    --bare-metal) MODE="bare-metal"; shift ;;
    --pods)
      [[ $# -ge 2 ]] || { echo "ERROR: --pods requires an integer value" >&2; exit 1; }
      PODS="$2"
      shift 2
      ;;
    --replicas)
      # Backwards-compatible alias for --pods
      [[ $# -ge 2 ]] || { echo "ERROR: --replicas requires an integer value" >&2; exit 1; }
      PODS="$2"
      shift 2
      ;;
    --templates)
      [[ $# -ge 2 ]] || { echo "ERROR: --templates requires an integer value" >&2; exit 1; }
      TEMPLATES="$2"
      shift 2
      ;;
    --target)
      [[ $# -ge 2 ]] || { echo "ERROR: --target requires a host:port address" >&2; exit 1; }
      TARGET="$2"
      shift 2
      ;;
    --insecure)
      INSECURE_FLAG="--insecure"
      shift
      ;;
    --ca-cert|--virtax-ca-cert)
      [[ $# -ge 2 ]] || { echo "ERROR: $1 requires a CA PEM file path" >&2; exit 1; }
      CA_CERT="$2"
      shift 2
      ;;
    --tls-server-name|--virtax-tls-server-name)
      [[ $# -ge 2 ]] || { echo "ERROR: $1 requires a server name" >&2; exit 1; }
      TLS_SERVER_NAME="$2"
      shift 2
      ;;
    --network-id)
      [[ $# -ge 2 ]] || { echo "ERROR: --network-id requires a network ID" >&2; exit 1; }
      NETWORK_ID="$2"
      shift 2
      ;;
    --image)
      [[ $# -ge 2 ]] || { echo "ERROR: --image requires an OCI image reference" >&2; exit 1; }
      BENCH_IMAGE="$2"
      shift 2
      ;;
    --markdown)
      FORMAT="markdown"
      shift
      ;;
    --output)
      [[ $# -ge 2 ]] || { echo "ERROR: --output requires a file path" >&2; exit 1; }
      OUT_FILE="$2"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 [--simulated|--bare-metal] [--pods N] [--templates T] [--target HOST:PORT] [--ca-cert PATH] [--tls-server-name NAME] [--network-id ID] [--image IMG] [--insecure] [--markdown] [--output PATH]"
      exit 0
      ;;
    *) echo "Unknown flag: $1" >&2; exit 1 ;;
  esac
done

if ! [[ "$TEMPLATES" =~ ^[0-9]+$ ]] || (( TEMPLATES < 1 )); then
  echo "ERROR: --templates must be an integer >= 1 (got '${TEMPLATES}')" >&2
  exit 1
fi
if ! [[ "$PODS" =~ ^[0-9]+$ ]] || (( PODS < TEMPLATES )); then
  echo "ERROR: --pods (${PODS}) must be an integer >= --templates (${TEMPLATES})" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

select_ctl() {
  local os arch candidate
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  arch="$(uname -m)"
  case "$arch" in
    x86_64) arch="amd64" ;;
    aarch64|arm64) arch="arm64" ;;
  esac
  candidate="${ROOT_DIR}/dist/vx-k8s-ctl-${os}-${arch}"
  if [[ -x "$candidate" ]]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  for fallback in "${ROOT_DIR}/dist/vx-k8s-ctl-darwin-arm64" "${ROOT_DIR}/dist/vx-k8s-ctl-linux-amd64"; do
    if [[ -x "$fallback" ]]; then
      printf '%s\n' "$fallback"
      return 0
    fi
  done
  return 1
}

if ! CTL="$(select_ctl)"; then
  echo "ERROR: vx-k8s-ctl binary not found in ${ROOT_DIR}/dist; run ./scripts/build-release.sh first." >&2
  exit 1
fi

if [[ "$MODE" == "auto" ]]; then
  if command -v virtax-module-look >/dev/null 2>&1 && [[ "$(uname -m)" == "x86_64" ]]; then
    MODE="bare-metal"
  else
    MODE="simulated"
  fi
fi

FMT_FLAG="--json"
if [[ "$FORMAT" == "markdown" ]]; then
  FMT_FLAG="--markdown"
fi

if [[ "$MODE" == "simulated" ]]; then
  echo "==> Running host check (informational; expected to exit non-zero off x86-64 Linux 6.17+ GCC):"
  "$CTL" verify-host || true
  echo ""
  echo "==> Running SIMULATED benchmark via ${CTL} (mockvirtax; NOT bare-metal)"
  "$CTL" benchmark --pods "$PODS" --templates "$TEMPLATES" --scale 0.25 "$FMT_FLAG" > "$OUT_FILE"
  cat "$OUT_FILE"
  exit 0
fi

# Strict bare-metal preflight (x86-64 Linux 6.17+ GCC-built kernel ONLY).
echo "==> Verifying host compatibility via ${CTL} verify-host..."
"$CTL" verify-host

BENCH_ARGS=(benchmark --pods "$PODS" --templates "$TEMPLATES" "$FMT_FLAG")
if [[ -n "$TARGET" ]]; then
  BENCH_ARGS+=(--target "$TARGET")
  if [[ -n "$INSECURE_FLAG" ]]; then
    BENCH_ARGS+=("$INSECURE_FLAG")
  fi
  if [[ -n "$CA_CERT" ]]; then
    BENCH_ARGS+=(--virtax-ca-cert "$CA_CERT")
  fi
  if [[ -n "$TLS_SERVER_NAME" ]]; then
    BENCH_ARGS+=(--virtax-tls-server-name "$TLS_SERVER_NAME")
  fi
  if [[ -n "$NETWORK_ID" ]]; then
    BENCH_ARGS+=(--network-id "$NETWORK_ID")
  fi
  if [[ -n "$BENCH_IMAGE" ]]; then
    BENCH_ARGS+=(--image "$BENCH_IMAGE")
  fi
fi

echo "==> Running BARE-METAL benchmark (pods=${PODS}, templates=${TEMPLATES}, target=${TARGET:-local-simulated})"
BENCH_OUT="$("$CTL" "${BENCH_ARGS[@]}")"

COW_REGIONS="unavailable"
if command -v virtax-module-look >/dev/null 2>&1; then
  COW_REGIONS="$(virtax-module-look regions 2>/dev/null || echo unavailable)"
fi

if [[ "$FORMAT" == "markdown" ]]; then
  {
    printf '%s\n\n' "$BENCH_OUT"
    echo "### CoW Memory Snapshot (\`virtax-module-look regions\`)"
    echo '```json'
    printf '%s\n' "$COW_REGIONS"
    echo '```'
  } > "$OUT_FILE"
  cat "$OUT_FILE"
  exit 0
fi

TIMESTAMP="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if command -v python3 >/dev/null 2>&1; then
  COW_JSON="$(python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))' <<< "$COW_REGIONS")"
else
  escaped="${COW_REGIONS//\\/\\\\}"
  escaped="${escaped//\"/\\\"}"
  escaped="${escaped//$'\n'/\\n}"
  escaped="${escaped//$'\r'/\\r}"
  escaped="${escaped//$'\t'/\\t}"
  COW_JSON="\"${escaped}\""
fi

cat > "$OUT_FILE" <<EOF
{
  "timestamp": "${TIMESTAMP}",
  "kernel": "$(uname -r)",
  "arch": "$(uname -m)",
  "benchmark": ${BENCH_OUT},
  "cowRegionsSnapshot": ${COW_JSON}
}
EOF
echo "Wrote ${OUT_FILE}"
