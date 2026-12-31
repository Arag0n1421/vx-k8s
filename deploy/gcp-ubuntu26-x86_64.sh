#!/usr/bin/env bash
set -euo pipefail

# Host provisioning & verification guide for GCP nested-virtualization instances.
# REQUIREMENT: x86-64 Linux 6.17+ (GCC-built kernel) ONLY.
# Hetzner Cloud VMs and ARM64 hosts are NOT supported.
#
# Example instance creation (run manually by operator — this script never calls cloud APIs):
#   gcloud compute instances create vx-k8s-host \
#     --zone=us-central1-a \
#     --machine-type=n2-standard-8 \
#     --enable-nested-virtualization \
#     --image-family=ubuntu-2604-lts-amd64 \
#     --image-project=ubuntu-os-cloud \
#     --boot-disk-size=100GB \
#     --boot-disk-type=pd-ssd

echo "==> Verifying host compatibility for Virtax (x86-64 Linux 6.17+ GCC kernel)"

ARCH="$(uname -m)"
if [[ "$ARCH" != "x86_64" ]]; then
  echo "ERROR: unsupported architecture '${ARCH}'. Virtax vx-k8s requires x86-64 ONLY (no ARM64)." >&2
  exit 1
fi

SYS_VENDOR="$(cat /sys/class/dmi/id/sys_vendor 2>/dev/null || echo unknown)"
PROD_NAME="$(cat /sys/class/dmi/id/product_name 2>/dev/null || echo unknown)"
if printf '%s %s' "$SYS_VENDOR" "$PROD_NAME" | grep -qiE 'hetzner.*vserver|hetzner.*cloud'; then
  echo "ERROR: Hetzner Cloud detected (${SYS_VENDOR} / ${PROD_NAME}). Hetzner Cloud is NOT supported." >&2
  echo "Use GCP n2-standard-8 (nested virt, Ubuntu 26.04 x86-64) or Hetzner Dedicated (EX44 / AX41-NVMe)." >&2
  exit 1
fi

KREL="$(uname -r)"
KMAJ="$(printf '%s' "$KREL" | cut -d. -f1)"
KMIN="$(printf '%s' "$KREL" | cut -d. -f2 | sed 's/[^0-9].*$//')"
if [[ -z "$KMAJ" || -z "$KMIN" ]] || (( KMAJ < 6 || (KMAJ == 6 && KMIN < 17) )); then
  echo "ERROR: kernel '${KREL}' is older than 6.17+. Upgrade to Linux 6.17+ (GCC-built)." >&2
  exit 1
fi
echo "OK: kernel=${KREL} arch=${ARCH}"

if [[ ! -e /dev/kvm ]]; then
  echo "ERROR: /dev/kvm not found. Enable nested virtualization (Intel VT-x / AMD-V)." >&2
  exit 1
fi
echo "OK: /dev/kvm present"

# Verify GCC-built kernel (required for out-of-tree virtax_host module builds).
if grep -qi clang /proc/version 2>/dev/null; then
  echo "ERROR: kernel appears Clang-built (/proc/version). Virtax requires a GCC-built kernel." >&2
  exit 1
fi
echo "OK: GCC-built kernel ($(cut -d' ' -f1-6 /proc/version))"

# Check CONFIG_MAPPING_DIRTY_HELPERS when kernel config is exposed.
CFG="/boot/config-${KREL}"
if [[ -r "$CFG" ]]; then
  if grep -q '^CONFIG_MAPPING_DIRTY_HELPERS=y' "$CFG"; then
    echo "OK: CONFIG_MAPPING_DIRTY_HELPERS=y"
  else
    echo "WARN: CONFIG_MAPPING_DIRTY_HELPERS not enabled in ${CFG}; verify Virtax host module build." >&2
  fi
fi

# Verify virtax_host kernel module ABI version 2 if loaded.
ABI_PATH=""
for p in /sys/module/virtax_host/parameters/abi /sys/module/virtax_host/parameters/abi_version; do
  if [[ -r "$p" ]]; then
    ABI_PATH="$p"
    break
  fi
done
if [[ -n "$ABI_PATH" ]]; then
  ABI="$(cat "$ABI_PATH")"
  echo "virtax_host ABI version: ${ABI} (${ABI_PATH})"
  if [[ "$ABI" != "2" ]]; then
    echo "ERROR: expected virtax_host ABI 2, found ${ABI}" >&2
    exit 1
  fi
else
  echo "INFO: virtax_host module not yet loaded (expected before Virtax install)."
fi

echo "==> Host checks completed successfully for x86-64 Linux 6.17+ (GCC)."
