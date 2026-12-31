#!/usr/bin/env bash
set -euo pipefail

# Bootstrap k3s control plane + vx-kubelet virtual node + vx-nodepool on
# x86-64 Linux 6.17+ (GCC-built kernel) hosts running Virtax v0.1.19+.
# Hetzner Cloud and ARM64 hosts are NOT supported.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
VIRTAX_TARGET="${VIRTAX_TARGET:-127.0.0.1:7400}"
VX_ZONE="${VX_ZONE:-bare-metal-x86-64}"
NODE_NAME="${VX_NODE_NAME:-virtax-${VX_ZONE}}"
BIN_DIR="${BIN_DIR:-/usr/local/bin}"

echo "==> Preflight checks (x86-64 Linux 6.17+ GCC kernel)"
ARCH="$(uname -m)"
if [[ "$ARCH" != "x86_64" ]]; then
  echo "ERROR: unsupported architecture '${ARCH}'. Requires x86-64 ONLY (no ARM64)." >&2
  exit 1
fi

SYS_VENDOR="$(cat /sys/class/dmi/id/sys_vendor 2>/dev/null || echo unknown)"
PROD_NAME="$(cat /sys/class/dmi/id/product_name 2>/dev/null || echo unknown)"
if printf '%s %s' "$SYS_VENDOR" "$PROD_NAME" | grep -qiE 'hetzner.*vserver|hetzner.*cloud'; then
  echo "ERROR: Hetzner Cloud detected (${SYS_VENDOR} / ${PROD_NAME}). Hetzner Cloud is NOT supported." >&2
  exit 1
fi

KREL="$(uname -r)"
KMAJ="$(printf '%s' "$KREL" | cut -d. -f1)"
KMIN="$(printf '%s' "$KREL" | cut -d. -f2 | sed 's/[^0-9].*$//')"
if [[ -z "$KMAJ" || -z "$KMIN" ]] || (( KMAJ < 6 || (KMAJ == 6 && KMIN < 17) )); then
  echo "ERROR: kernel '${KREL}' is older than 6.17+. Requires x86-64 Linux 6.17+ (GCC-built)." >&2
  exit 1
fi
if grep -qi clang /proc/version 2>/dev/null; then
  echo "ERROR: Clang-built kernel detected; Virtax requires a GCC-built kernel." >&2
  exit 1
fi
if [[ ! -e /dev/kvm ]]; then
  echo "ERROR: /dev/kvm missing. Enable VT-x / AMD-V (or GCP nested virtualization)." >&2
  exit 1
fi
if [[ -r /sys/module/virtax_host/parameters/abi_version ]]; then
  ABI="$(cat /sys/module/virtax_host/parameters/abi_version)"
  if [[ "$ABI" != "2" ]]; then
    echo "ERROR: expected virtax_host ABI 2, found ${ABI}" >&2
    exit 1
  fi
fi

echo "==> Installing k3s server (disabling traefik/servicelb; restrictive 0600 kubeconfig mode)"
if ! command -v k3s >/dev/null 2>&1; then
  command -v curl >/dev/null 2>&1 || { echo "ERROR: curl is required to install k3s." >&2; exit 1; }
  curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable=traefik --disable=servicelb --write-kubeconfig-mode=0600" sh -
fi

export KUBECONFIG="/etc/rancher/k3s/k3s.yaml"

echo "==> Installing vx-k8s binaries into ${BIN_DIR}"
for bin in vx-kubelet vx-nodepool vx-k8s-guest vx-k8s-ctl; do
  src="${ROOT_DIR}/dist/${bin}-linux-amd64"
  if [[ -f "$src" ]]; then
    sudo install -m 0755 "$src" "${BIN_DIR}/${bin}"
  else
    echo "WARN: ${src} not found; run scripts/build-release.sh first." >&2
  fi
done

echo "==> Applying least-privilege RBAC manifests"
kubectl apply -f "${SCRIPT_DIR}/manifests/rbac.yaml"

echo "==> Ready to launch (supply bearer token via VIRTAX_TOKEN env or --virtax-token-file, and cluster CA via --virtax-ca-cert=.virtax-state/ca.pem):"
echo "  ${BIN_DIR}/vx-kubelet --kubeconfig=\"${KUBECONFIG}\" --virtax-target=\"${VIRTAX_TARGET}\" --virtax-ca-cert=/path/to/ca.pem --zone=\"${VX_ZONE}\" --node-name=\"${NODE_NAME}\" --metrics-addr=127.0.0.1:9102"
echo "  ${BIN_DIR}/vx-nodepool --kubeconfig=\"${KUBECONFIG}\" --virtax-target=\"${VIRTAX_TARGET}\" --virtax-ca-cert=/path/to/ca.pem --pool=burst --min-workers=0 --max-workers=16 --metrics-addr=127.0.0.1:9103"
echo "  Note: target host must run x86-64 Linux 6.17+ (GCC-built kernel)."
