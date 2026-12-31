#!/usr/bin/env bash
set -euo pipefail

# Dedicated bare-metal setup & verification for Hetzner EX44 / AX41-NVMe.
# IMPORTANT:
#   - Supported: Hetzner DEDICATED servers (EX44, AX41-NVMe) running
#     x86-64 Linux 6.17+ (GCC-built kernel) via Ubuntu 24.04 + linux-generic-hwe-24.04.
#   - NOT supported: Hetzner Cloud VMs (no KVM/nested virt support for Virtax) or ARM64.

echo "==> Checking hardware is dedicated x86-64 bare metal (refusing Hetzner Cloud & ARM64)"

ARCH="$(uname -m)"
if [[ "$ARCH" != "x86_64" ]]; then
  echo "ERROR: unsupported architecture '${ARCH}'. Requires x86-64 Linux 6.17+ (GCC) ONLY." >&2
  exit 1
fi

SYS_VENDOR="$(cat /sys/class/dmi/id/sys_vendor 2>/dev/null || echo unknown)"
PROD_NAME="$(cat /sys/class/dmi/id/product_name 2>/dev/null || echo unknown)"
if printf '%s %s' "$SYS_VENDOR" "$PROD_NAME" | grep -qiE 'hetzner.*vserver|hetzner.*cloud|openstack|qemu|kvm'; then
  echo "ERROR: detected virtualized cloud host (${SYS_VENDOR} / ${PROD_NAME})." >&2
  echo "Hetzner Cloud is NOT supported. Use Hetzner Dedicated (EX44 / AX41-NVMe)." >&2
  exit 1
fi
if command -v systemd-detect-virt >/dev/null 2>&1; then
  VIRT="$(systemd-detect-virt --vm 2>/dev/null || true)"
  if [[ -n "$VIRT" && "$VIRT" != "none" ]]; then
    echo "ERROR: detected VM hypervisor '${VIRT}'. Hetzner Cloud / virtualized hosts are refused by this dedicated-metal script." >&2
    exit 1
  fi
fi
echo "OK: hardware=${SYS_VENDOR} / ${PROD_NAME}"

if [[ ! -e /dev/kvm ]]; then
  echo "ERROR: /dev/kvm missing. Enable VT-x/AMD-V in BIOS on dedicated server." >&2
  exit 1
fi

if [[ "${1:-}" == "--install-hwe" ]]; then
  echo "==> Installing Ubuntu 24.04 HWE kernel (linux-generic-hwe-24.04 -> 6.17+)"
  sudo apt-get update
  sudo apt-get install -y linux-generic-hwe-24.04 build-essential gcc
  echo "Reboot required to boot into the 6.17+ HWE GCC-built kernel."
  exit 0
fi

KREL="$(uname -r)"
KMAJ="$(printf '%s' "$KREL" | cut -d. -f1)"
KMIN="$(printf '%s' "$KREL" | cut -d. -f2 | sed 's/[^0-9].*$//')"
if [[ -z "$KMAJ" || -z "$KMIN" ]] || (( KMAJ < 6 || (KMAJ == 6 && KMIN < 17) )); then
  echo "ERROR: kernel '${KREL}' < 6.17. Re-run with '--install-hwe' and reboot." >&2
  exit 1
fi
if grep -qi clang /proc/version 2>/dev/null; then
  echo "ERROR: Clang-built kernel detected; Virtax requires a GCC-built kernel." >&2
  exit 1
fi

CFG="/boot/config-${KREL}"
if [[ -r "$CFG" ]]; then
  if grep -q '^CONFIG_MAPPING_DIRTY_HELPERS=y' "$CFG"; then
    echo "OK: CONFIG_MAPPING_DIRTY_HELPERS=y"
  else
    echo "WARN: CONFIG_MAPPING_DIRTY_HELPERS not enabled in ${CFG}; verify Virtax host module build." >&2
  fi
fi

if [[ -r /sys/module/virtax_host/parameters/abi_version ]]; then
  ABI="$(cat /sys/module/virtax_host/parameters/abi_version)"
  if [[ "$ABI" != "2" ]]; then
    echo "ERROR: virtax_host ABI=${ABI} (want 2)" >&2
    exit 1
  fi
  echo "OK: virtax_host ABI=2"
else
  echo "INFO: virtax_host module not yet loaded (expected before Virtax install)."
fi

echo "==> Dedicated x86-64 Linux ${KREL} (GCC) ready for Virtax + vx-k8s."
