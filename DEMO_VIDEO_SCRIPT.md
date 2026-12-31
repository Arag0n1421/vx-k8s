# `vx-k8s` Demo Video Script (Target Runtime: 2m 45s — Hard Cap: 2m 50s)

> Format: Straight screen recording + crisp technical voiceover. Zero slides, zero fluff. Production target hardware stated accurately everywhere: **`x86-64 Linux 6.17+ (GCC-built kernel)` ONLY**.

---

## Pre-Recording Checklist (Off-Camera)

- Terminal font `15pt`, dark high-contrast theme, `1920x1080` window (`120x32`).
- Pre-build all 5 static stripped release binaries:
  ```bash
  cd /path/to/vx-k8s
  source ../.toolchain-env.sh && ./scripts/build-release.sh
  ```

---

## Shot-by-Shot Blueprint (Total: `02:45`)

### Shot 1 — Pitch & Architecture (`00:00 – 00:22`, 22s)
- **Visual:** `README.md` Mermaid diagram + side-by-side layout of `pkg/virtax`, `internal/provider`, `internal/probes`, `internal/cowstats`, `internal/guestservice`, and `internal/nodepool`.
- **Voiceover:**
  > "`vx-k8s` makes Virtax `v0.1.21` microVMs a first-class Kubernetes compute plane. KubeVirt and Kata cold-boot every pod from scratch. `vx-k8s` maps pods onto warm memory `Point`s with single-flight capture, real Kubelet HTTPS API + probes, per-pod eBPF egress, CoW RAM metrics, Linux guest clone hooks, and a scale-to-zero k3s worker autoscaler — powered by a new idiomatic Go SDK."

### Shot 2 — Preflight (`verify-host`) + Benchmark (`00:22 – 00:55`, 33s)
- **Visual:** Run live:
  ```bash
  ./dist/vx-k8s-ctl-darwin-arm64 verify-host || true
  ./dist/vx-k8s-ctl-darwin-arm64 benchmark --pods 50 --templates 5 --markdown
  ```
  *(On an `x86-64 Linux 6.17+` GCC bare-metal server, swap in `./dist/vx-k8s-ctl-linux-amd64` and run `./benchmarks/run-bench.sh --bare-metal --target 127.0.0.1:7400 --ca-cert .virtax-state/ca.pem`.)*
- **Voiceover:**
  > "`verify-host` enforces every Virtax `v0.1.21` host rule — refusing ARM64, Clang kernels, pre-6.17 Linux, missing `/dev/kvm`, and Hetzner Cloud VMs, while checking `CONFIG_MAPPING_DIRTY_HELPERS=y` and `virtax_host` ABI `2`. Then `benchmark` runs 50 pods across 5 warm-`Point` templates in explicit `SIMULATED` mode against `mockvirtax` (or `LIVE` with `alpine:3.20` and `--virtax-ca-cert`), keeping Virtax's published bare-metal reference numbers strictly separate."

### Shot 3 — Upstream Rust Source Discoveries (`00:55 – 01:25`, 30s)
- **Visual:** Show `internal/provider/networking.go` (`buildEgressProto`) and `cmd/vx-k8s-ctl/main.go` / `deploy/manifests/04-probed-configmap-egress-pod.yaml`, then run:
  ```bash
  ./dist/vx-k8s-ctl-darwin-arm64 inspect-annotations deploy/manifests/*.yaml
  ```
- **Voiceover:**
  > "Reading `boxd-sh/virtax` `v0.1.21`'s Rust source caught a critical eBPF trap: `egress.rs` is **default-ALLOW** on fallthrough, and an empty rule list lets everything out. So `vx-k8s` emits an explicit trailing `ACTION_DENY 0.0.0.0/0` — capping allowlists at 31 rules plus 1 catch-all deny inside Virtax's 32-slot map. Our showcase manifest combines `ConfigMap`, `Secret` (`sto_*`), all 3 probes, egress `10.0.0.0/8`, sidecar, and `checkpoint-on-ready`."

### Shot 4 — Live Kubelet API, Probes & 200-Pod Chaos Test (`01:25 – 02:05`, 40s)
- **Visual:** Run the real Virtual-Kubelet E2E test + 200-pod chaos test:
  ```bash
  source ../.toolchain-env.sh
  go test -v -race ./internal/provider -run 'TestE2EVirtualKubeletFullLifecycle|TestScaleChaos200Pods'
  ```
- **Voiceover:**
  > "Our E2E test boots real Virtual-Kubelet `NodeController` and `PodController` with `fake.Clientset` and loopback TLS 1.2+ Kubelet API — exercising `/runningpods/`, streaming `/containerLogs/`, `/stats/summary`, probe-gated warm capture, sidecar isolation, hibernation, wake, and live-move. And our 200-pod chaos test across 10 templates with continuous event-stream drops and `Unavailable` faults caught a real `Points.Pin` idempotency leak; once fixed, it hits **10 captures, 190 warm clones (`95%`), zero leaked machines or disks, and zero races**."

### Shot 5 — Guest Hooks, Nodepool, `cowstats` & Release Binaries (`02:05 – 02:30`, 25s)
- **Visual:** Flash `internal/guestservice/sys_linux.go`, `internal/nodepool/k8s_drainer.go`, `internal/cowstats/parser.go`, and verify checksums:
  ```bash
  (cd dist && shasum -a 256 -c sha256sums.txt) && file dist/*
  ```
- **Voiceover:**
  > "`vx-k8s-guest` handles Linux `sethostname`, `/dev/urandom` + `RNDADDENTROPY`, symlink-safe `k3s-agent` reset, and `SIGHUP`. `vx-nodepool` uses shared informers, PDB-honoring cordon/drain before hibernate, and write-only `sto_*` `K3S_TOKEN`. `cowstats` parses `virtax-module-look` JSONL at 65% fewer allocations. All 5 binaries are static stripped ELFs/Mach-O verified by SHA-256."

### Shot 6 — Bare-Metal Repro & Honest Trade-Offs (`02:30 – 02:45`, 15s)
- **Visual:** Briefly show `deploy/gcp-ubuntu26-x86_64.sh`, `deploy/hetzner-dedicated-x86_64.sh`, and `README.md` Honest Limitations.
- **Voiceover:**
  > "Production KVM runs on **`x86-64 Linux 6.17+` (GCC-built kernel)** only — GCP `n2-standard-8` nested virt or Hetzner Dedicated `EX44`/`AX41-NVMe`, never ARM64 or Hetzner Cloud. Apache-2.0 source and full honest limits are in the repo. Thanks for watching!"
