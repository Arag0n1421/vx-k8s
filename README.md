# `vx-k8s`

**`vx-k8s` turns Virtax `v0.1.21` microVMs into a first-class Kubernetes compute plane — single-flight warm-`Point` cloning, a TLS 1.2+/mTLS Kubelet API with probes, volumes, sidecars, and eBPF egress, scale-to-zero pods and k3s workers, and live-move across hosts — built on a new Go SDK over Virtax's native gRPC API.**

Unlike **KubeVirt** or **Kata Containers**, which cold-boot every pod from scratch on scale-out and cannot freeze or migrate live guest RAM as a cluster primitive, `vx-k8s` maps Kubernetes directly onto Virtax's `Machine`, `Disk`, `Network`, `Point`, `Fs`, `Host`, and `virtax.init.Guest` primitives plus Raft-indexed `Cluster.Events`.

> **Hardware Requirement:** Production KVM requires **`x86-64 Linux 6.17+ (GCC-built kernel)` ONLY** (no ARM64, no Clang kernels, no Hetzner Cloud VMs). Local `-race` tests and `SIMULATED` benchmarks run anywhere via `mockvirtax`.

## Architecture

```mermaid
flowchart LR
  K8S["k3s / Kubernetes API"] <-->|"Nodes / Pods / Leases /\nConfigMaps / Secrets"| KUB["vx-kubelet\n(Kubelet HTTPS API + Probes +\nVolumes/Env + eBPF Egress +\nSidecars + cowstats)"]
  K8S -->|"Informer / Cordon / Drain"| NP["vx-nodepool\n(Warm-Point k3s autoscaler +\nsto_* K3S_TOKEN + /metrics)"]
  CTL["vx-k8s-ctl\n(demo · benchmark · verify-host)"] --> KUB
  KUB --> SDK["pkg/virtax\n(Go SDK v0.1.21: event-driven\nWaitForPhase, ExecStream, Fs.Write)"]
  NP --> SDK
  SDK <-->|"gRPC :7400"| CP["Virtax Control Plane\n(v0.1.21 + Cluster.Events)"]
  CP <--> W1["Worker 1\n(virtax_host.ko ABI 2)"]
  CP <--> W2["Worker 2\n(virtax_host.ko ABI 2)"]
  W1 -.->|"Live-Move (HeldStill)"| W2
  W1 --- G["vx-k8s-guest\n(sethostname + RNDADDENTROPY +\nk3s reset + SIGHUP)"]
  W2 --- G
```

- **`pkg/virtax`** — Go SDK over 16 `v0.1.21` services: TLS/mTLS + self-signed cluster CA loader (`LoadTLSConfig` / `--virtax-ca-cert` for `.virtax-state/ca.pem`), jitter retries limited to idempotent RPCs, typed sentinels (`ErrLayerDepthExceeded`, `ErrNotGiven`), **event-driven `WaitForPhase`** (`Cluster.Events` + fallback poll), **bidirectional `ExecStream`** (zero buffering), `WriteFile` (`Fs.Write` 32 KiB chunks), `CreateFromPoint`, `CaptureAndPinPoint`, `HibernateAndWait`, `WakeAndWait`, `LiveMoveAndMeasure`, `LoadToken` (env/file only), and `RedactAttr` JSON logging.
- **`cmd/vx-kubelet`** (`internal/{provider,probes,pointcache,reaper,annotations,cowstats}`) — Virtual Kubelet provider serving `virtual-kubelet/node/api.AttachPodRoutes` over TLS 1.2+/mTLS (`/runningpods/`, `/pods`, streaming `/containerLogs/`, `/exec/`, `/stats/summary`); `StartupProbe`/`ReadinessProbe`/`LivenessProbe` (`Exec`/`TCPSocket`/`HTTPGet`) gating warm-`Point` capture; `ConfigMap`/`Secret` (`EnvFrom`, `ValueFrom`, `FieldRef`, write-only `virtax-secret:<store>/<key>` → `EnvValue_Secret`), `Fs.Write` projection, and `EmptyDir` disks; sidecars (K8s Secret env redacted in guest JSON) with `[sidecar:<name>] ` log filtering; IPv4 eBPF egress; auto-flatten at `maxLayerDepth=8`; `Resync` recovery; idle hibernation + `Host` wake; live-move; and `cowstats` Prometheus gauges (`vx_k8s_cow_*`).
- **`cmd/vx-nodepool`** (`internal/nodepool`) — Scale-to-zero `k3s-agent` pool backed by a pinned seed `Point`: `KubeClusterScaler` informers, PDB-honoring `K8sNodeDrainer` (`policy/v1` `Eviction` + cordon/uncordon), write-only `sto_*` `K3S_TOKEN`, wake-before-fork, LRU/MRU order, dead-worker pruning, `MinWorkers` floor, and Slowloris-safe `/metrics` + `/healthz` (`127.0.0.1:9103`, avoiding `vx-kubelet`'s `:9102`).
- **`cmd/vx-k8s-guest`** (`internal/guestservice`) — `virtax.init.Guest` over `0660`/`0600` Unix socket (`1 MiB` max msg): atomic Downward API files (`fsync`+rename+dir `fsync`), direct `exec.CommandContext` pre-freeze hooks (`<= 4s` inside `virtax-init`'s `5s` limit), Linux clone resets (`sethostname`, `/dev/urandom` + `RNDADDENTROPY` `0x40085203`, symlink-safe prefix-confined `k3s-agent` reset, `O_NOFOLLOW` PID `> 1` `SIGHUP`), opt-in system `machine-id`, and `after-wake` tracking.
- **`cmd/vx-k8s-ctl`** + **`internal/mockvirtax`** — `demo`, `benchmark` (`SIMULATED` or `--target` `LIVE` using pullable `docker.io/library/alpine:3.20` + `--virtax-ca-cert`), `verify-host` (`x86-64 Linux 6.17+ GCC` + `/dev/kvm` + `CONFIG_MAPPING_DIRTY_HELPERS` + Hetzner Cloud DMI refusal + `virtax_host` ABI `2`), and `inspect-annotations`; backed by an in-process `v0.1.21` gRPC mock (`Fs`, `DiskFrozen`/`DiskInUse`, 32-rule egress cap, depth `<= 8`, fault injection, Raft-indexed events).

## Upstream Rust Source & Live Virtax `v0.1.28` Discoveries

Inspecting `boxd-sh/virtax` `v0.1.19`–`v0.1.28` and `virtual-kubelet` `v1.14.1` — plus running live KVM benchmarks on GCP `n2-standard-8` (Ubuntu 26.04, Linux `7.0.0-1022-gcp` GCC, `virtax_host` ABI `2`) — caught **seven real production bugs** fixed here:

1. **eBPF egress is `default-ALLOW` (`worker/ebpf/src/egress.rs`, `worker/network/src/entries.rs`):** `first_match()` returns `true` on fallthrough, and `Egress::Rules([])` compiles to `verdict::RULES` with `count=0` (allows everything). `vx-k8s` emits `ACTION_DENY 0.0.0.0/0` for `"none"` and appends a trailing `ACTION_DENY 0.0.0.0/0` to allowlists (max **31 allow + 1 deny = 32 IPv4 slots**).
2. **`SkipDownwardAPIResolution` stall (`virtual-kubelet v1.14.1`):** Real `PodController` stalled (`qLen=1 qInProc=0`) with zero `CreatePod` calls until `SkipDownwardAPIResolution: true` was set (`cmd/vx-kubelet/main.go`); `vx-k8s` resolves env/secrets itself.
3. **`virtual-kubelet v1.14.1` swapped timeout & shutdown deadlock:** `node/api/server.go:81-82` swaps `StreamCreationTimeout`/`StreamIdleTimeout` on `HandlePortForward`, and `node.go:275`'s buffered-1 `chStatusUpdate` channel can deadlock on teardown; `vx-k8s` guards status emits with `ctx.Err()` before and after `buildNodeStatus`.
4. **`Points.Pin` idempotency leak (caught by `TestScaleChaos200Pods`):** Transient `codes.Unavailable` on `Points.Pin` right after `Machines.Capture` committed caused retries to capture duplicate `Point`s (`14` vs `10`). Adding `WithIdempotentCall()` to `Points.Pin` and best-effort cleanup `Remove` calls eliminated all duplicates and leaks.
5. **Live `Disk.FromImage` is asynchronous (caught on live Virtax `v0.1.28`):** Calling `Machine.Create` immediately after `Disk.FromImage` returns `FailedPrecondition: it is still being made`. Added `pkg/virtax.WaitForDiskReady()` before `Machine.Create` across `internal/provider`, `internal/nodepool`, and `CreateFromPoint`.
6. **Live `Machine.Create` auto-starts (`phase=STOPPED, wanted=RUNNING`):** Calling `Machine.Start` right after `Machine.Create` returns `FailedPrecondition: the machine cannot do this in the phase it is in`. Guarded `Machine.Start` on `wanted != PHASE_RUNNING`.
7. **Live `Machines.Remove` rejects running/hibernated VMs:** `DeletePod` and error cleanup now stop and wait for `PHASE_STOPPED` on `FailedPrecondition` before `Machines.Remove`, leaving **0 leaked machines** after a 30-pod live KVM burst.

See [`docs/ARCHITECTURE_DEEP_DIVE.md`](./docs/ARCHITECTURE_DEEP_DIVE.md) for full proto/placement/eBPF/guest details.

## Verified Numbers (Strictly Separated)

### (a) Live Virtax `v0.1.28` KVM Benchmark (`MODE: LIVE` — GCP `n2-standard-8`, Ubuntu 26.04, Linux `7.0.0-1022-gcp` GCC, `virtax_host` ABI `2`)

> Measured live via `vx-k8s-ctl benchmark --target 10.132.0.2:7400 --insecure --virtax-token-file .api-key --pods 30 --templates 5 --markdown` against a real single-node Virtax `0.1.28` cluster (`ctl-0`, `worker-0`, `ingress-0`, 64 GiB pool, `docker.io/library/alpine:3.20`). **30 real KVM microVMs across 5 templates (`5` captures, `25` warm-`Point` clones = `83.3%` hit rate), `31.28x` speedup (`cold_p50 / clone_p50`), total wall time `11.16 s`, `0` leaked machines post-cleanup** (a 20-pod / 4-template run hit **`56.06x`**, `clone_p50 = 33.95 ms`).

| Operation (Live KVM — Nested Virt GCP `n2-standard-8`) | Count | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Cold OCI boot baseline (`alpine:3.20`) | 1 | 1945.24 ms | 1945.24 ms | 1945.24 ms | 1945.24 ms |
| Single-flight warm-`Point` capture | 5 | 3962.00 ms | 5000.28 ms | 5000.28 ms | 5000.28 ms |
| Warm-`Point` clone fan-out | 25 | **62.19 ms** | 80.75 ms | 234.38 ms | 234.38 ms |
| Hibernate (scale-to-zero) | 5 | **177.14 ms** | 2836.15 ms | 2836.15 ms | 2836.15 ms |
| Wake (control-plane `WakeAndWait`) | 5 | **67.44 ms** | 142.34 ms | 142.34 ms | 142.34 ms |
| Live-move | 0 | — | — | — | skipped (single-worker cluster; needs `>= 2` workers) |

### (b) Local Microbenchmarks (`go1.27.5 darwin/arm64`, Apple M1 — Exact `B/op` & `allocs/op`)

| Benchmark | Prior | Current | Delta |
|---|---:|---:|---|
| `BenchmarkParseValidAnnotations-8` | `80 B/op`, `2 allocs` | **`0 B/op`, `0 allocs`** | Zero-alloc ASCII parser |
| `BenchmarkParseAnnotationsWithEgress/DenyAll-8` | — | **`0 B/op`, `0 allocs`** | Zero-alloc fast path |
| `BenchmarkParseAnnotationsWithEgress/Allowlist5-8` | `240 B/op`, `7 allocs` | **`128 B/op`, `4 allocs`** | **-47% B/op, -43% allocs** |
| `BenchmarkComputeTemplateKey-8` | `528 B/op`, `38 allocs` | **`48 B/op`, `1 allocs`** | **-91% B/op, -97% allocs** |
| `BenchmarkCacheGetOrCaptureHit-8` / `PodResourceLabels-8` | — | **`0 B/op`, `0 allocs`** | Zero-alloc fast paths |
| `BenchmarkFormatLogLine/WithTimestamp-8` | `176 B/op`, `4 allocs` | **`112 B/op`, `1 allocs`** | **-36% B/op, -75% allocs** |
| `BenchmarkFormatLogLine/PooledStreamWithTimestamp-8` | *(new)* | **`0 B/op`, `0 allocs`** | Zero-alloc `sync.Pool` stream |
| `BenchmarkParseJSONL32Machines-8` (`cowstats`) | `113935 B/op`, `320 allocs` | **`39505 B/op`, `290 allocs`** | **-65% B/op, -30 allocs** |
| `BenchmarkComputeSummary32Machines-8` (`cowstats`) | `12260 B/op`, `16 allocs` | **`4954 B/op`, `4 allocs`** | **-60% B/op, -75% allocs** |

### (c) 200-Pod Chaos Test (`TestScaleChaos200Pods`, `-race`)

200 concurrent pods across 10 templates with continuous `Cluster.Events` drops, transient `Unavailable` bursts, 20 mid-flight `DeletePod` cancellations, live-moves, and hibernate/wake: **`captures=10`**, **`points=10`**, **`cold=9`**, **`clone=191` (`95.5%` hit)**, **`wakeCount=10`**, **`cancelHits=20`**, **`remainingFrozenPointDisks=10`**, **`0` leaked machines/disks/goroutines/races**.

### (d) `vx-k8s-ctl benchmark --pods 50 --templates 5` (`MODE: SIMULATED`, `0.25x` Standalone)

> **Not bare-metal KVM data.** `mockvirtax` `ProfileBareMetal.Scale(0.25)` on M1 (`clone_p50` varies with host load; observed `3.82x–8.47x`, standalone Cycle 25 run: **`5.33x`**, `5` captures, `45` clones = `90.0%` hit, total `2156.61 ms`).

| Operation | Count | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Cold OCI boot baseline | 3 | 347.95 ms | 352.02 ms | 352.02 ms | 352.02 ms |
| Single-flight warm-`Point` capture | 5 | 387.54 ms | 387.71 ms | 387.71 ms | 387.71 ms |
| Warm-`Point` clone fan-out | 45 | 65.30 ms | 67.13 ms | 68.14 ms | 68.14 ms |
| Hibernate / Wake (`Host` ingress) | 5 | 42.05 / 48.04 ms | 48.37 / 52.18 ms | 48.37 / 52.18 ms | 48.37 / 52.18 ms |
| Live-move total / pause (`HeldStill`) | 5 | 37.18 / 7.00 ms | 38.10 / 7.00 ms | 38.10 / 7.00 ms | 38.10 / 7.00 ms |

### (e) Virtax Upstream Bare-Metal Reference (`docs.virtax.dev/internals/performance.md`)

2× EPYC 9354, 755 GiB RAM, 100 GbE, Linux 6.17, NVMe/TCP (`e446862e`): cold boot **`685 ms`** · capture **`118 ms`** · start `Point` **`87 ms` (`+52 ms` CoW disk)** · hibernate/wake pinned (2 GiB) **`155 ms` / `93 ms`** · live-move total/pause (p50 load) **`124 ms` / `31 ms`**.

## Quickstart & Bare-Metal Repro

**Local build, preflight, demo, benchmark & manifest validation:**
```bash
./scripts/build-release.sh
./dist/vx-k8s-ctl-darwin-arm64 verify-host || true
./dist/vx-k8s-ctl-darwin-arm64 demo --replicas 10 --scale 0.25
./dist/vx-k8s-ctl-darwin-arm64 benchmark --pods 50 --templates 5 --markdown
./dist/vx-k8s-ctl-darwin-arm64 inspect-annotations deploy/manifests/*.yaml
```
Manifests: `01-warm-point-deployment.yaml`, `02-scale-to-zero-service.yaml`, `03-live-move-pod.yaml`, **`04-probed-configmap-egress-pod.yaml`** (`ConfigMap` + `Secret` `envFrom`/volumes, all 3 probes, `egress: "10.0.0.0/8"`, sidecar, `checkpoint-on-ready`), and least-privilege **`rbac.yaml`** (zero wildcards, read-only `secrets` on `vx-kubelet`, `pods/eviction` `create` + `nodes` `patch` on `vx-nodepool`).

**Bare-metal (`x86-64 Linux 6.17+` GCC-built kernel ONLY):**
1. **GCP nested virt** (`n2-standard-8`, Ubuntu 26.04 `x86-64` kernel `7.0`): `./deploy/gcp-ubuntu26-x86_64.sh`.
2. **Hetzner Dedicated** (`AX41-NVMe` / `EX44`): `./deploy/hetzner-dedicated-x86_64.sh --install-hwe`, reboot into `6.17+`, re-run without flags. **Hetzner Cloud VMs are refused.**
3. **k3s + RBAC:** `./deploy/k3s-virtax-setup.sh` (`0600` kubeconfig; `VIRTAX_TOKEN` env or `--virtax-token-file` + `--virtax-ca-cert=.virtax-state/ca.pem`).
4. **Benchmark + CoW snapshot:** `./benchmarks/run-bench.sh --bare-metal --target 127.0.0.1:7400 --ca-cert .virtax-state/ca.pem --pods 50 --templates 5 --output results.json`.

## Honest Limitations

- **Host requirement:** `virtax_host.ko` (ABI `2`) requires **`x86-64 Linux 6.17+ (GCC-built kernel)`** only (no ARM64, Clang kernels, or Hetzner Cloud). Linux guest syscalls (`sethostname`, `RNDADDENTROPY`) are cross-vetted and cross-compiled on macOS, not yet exercised on a live KVM microVM kernel.
- **Auto-wake scope:** `virtax.dev/expose-host` (`wakes=true`) wakes hibernated pods **only on `http`, `tls`, and `pass` `Host` ingress** — not SSH gateways or raw internal TCP.
- **Storage `fsync` caveat (`storage.md`):** Worker storage servers ack 4 KiB write+`fsync` (`0.083 ms` median) with up to **2 GiB unpushed per disk**.
- **Single-node live-move:** Local file pools cannot add a second worker or run `Machine.Move`; live-move needs ≥2 workers + NVMe/TCP, S3 Express One Zone, or GCS zonal bucket storage.
- **Leader probes & secrets:** `checkpoint-on-ready` leader probes run before pod-specific `ConfigMap`/`Secret` `Fs.Write` projection so secrets never enter shared `Point`s.
- **Out of scope:** CSI/PVCs, Kubernetes `NetworkPolicy` (use `virtax.dev/egress`), and admission checks on raw `virtax.dev/point` IDs (`fork-from` is same-namespace by default).

## Rule 4 Disclosure & License

Built from scratch during the Virtax Holiday Hackathon (Dec 21, 2026 – Jan 2, 2027). Third-party inputs: unmodified `.proto` files in `third_party/virtax-proto/` from `boxd-sh/virtax` **`v0.1.21`** (`defc4b89c7bf02fb8206424f1e828d8444fabe9f`, Apache-2.0 per upstream `REUSE.toml`) and Go modules in `go.mod`. `vx-k8s` is **Apache-2.0** ([`LICENSE`](./LICENSE)); upstream `boxd-sh/virtax` uses three-tier `REUSE.toml` licensing (Edge Apache-2.0, Core PolyForm NC 1.0.0 + Small Company Exception, Kernel/eBPF GPL-2.0-only).

## Submission `about` Draft (`virtax.dev/hackathon/submit`)

> `vx-k8s` turns Virtax (`v0.1.21`–`v0.1.28`) microVMs into a first-class Kubernetes compute plane with a TLS 1.2+/mTLS Virtual Kubelet provider (`vx-kubelet`), a scale-to-zero k3s-agent autoscaler (`vx-nodepool`), a Linux `virtax.init.Guest` daemon (`vx-k8s-guest`), an idiomatic Go SDK (`pkg/virtax`), and `mockvirtax` + `vx-k8s-ctl`. It maps pod bursts onto single-flight warm-`Point` capture gated on `StartupProbe`/`ReadinessProbe`, waits for async `Disk.FromImage` readiness (`WaitForDiskReady`) and `wanted=RUNNING` auto-start semantics, auto-flattens CoW chains before depth 8, projects `ConfigMap`/`Secret` files via `Fs.Write` (`virtax-secret:<store>/<key>` → write-only `EnvValue_Secret`), enforces IPv4 eBPF egress with an explicit trailing `ACTION_DENY 0.0.0.0/0` (fixing Virtax's `default-ALLOW` fallthrough), supports sidecars with redacted secret metadata, exports `virtax-module-look` CoW RAM gauges, hibernates idle pods and drained workers to zero RAM with `Host` ingress wake (`http`/`tls`/`pass`), and live-moves running pods across hosts. Verified live on Virtax `v0.1.28` KVM (GCP `n2-standard-8`, Ubuntu 26.04 Linux `7.0.0-1022-gcp` GCC, `virtax_host` ABI `2`): 30 real microVMs across 5 templates achieved `62.19 ms` p50 warm-`Point` clone fan-out vs `1945.24 ms` cold OCI boot (**`31.28x` speedup**; `56.06x` / `33.95 ms` p50 on 20-pod burst), `177.14 ms` hibernate, `67.44 ms` wake, and `0` leaked machines post-cleanup. All 11 test packages (incl. real Virtual-Kubelet E2E and 200-pod chaos at 95.5% warm-clone hits and 0 leaks) pass `go test -race` and cross-compile to 5 SHA-256-verified static binaries.
