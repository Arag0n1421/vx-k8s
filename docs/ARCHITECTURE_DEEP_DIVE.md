# Architecture Deep Dive — Virtax `v0.1.19` & Virtual-Kubelet `v1.14.1`

This document records exact wire-level, placement, eBPF, guest-init, and Kubelet API invariants verified directly from upstream **`boxd-sh/virtax` `v0.1.19`**, **`github.com/virtual-kubelet/virtual-kubelet` `v1.14.1`**, and **`k8s.io/kubelet` `v0.37.1`**.

> **Target Host Hardware:** `x86-64 Linux 6.17+ (GCC-built kernel)` only. All OCI disks created by `vx-k8s` explicitly request `ARCHITECTURE_X86_64`.

---

## 1. Placement, Memory Overcommit & Pinning Invariants

Source: `boxd-sh/virtax@v0.1.19/cluster/src/apply/place.rs` and `cluster/src/apply/pin.rs`.

| Mechanism | Verified Upstream Invariant | `vx-k8s` Design Consequence |
| --- | --- | --- |
| **Overcommit ratio** | `ratio(member)` defaults to `2.0x` when `member.overcommit` is unset. Explicit values are `Most::Times(times)` or `Most::Disabled(_)`. | `ConfigureNode` reports raw `Cluster.Totals` CPUs/memory; admission relies on Virtax's authoritative Raft scheduler rather than duplicating overcommit math client-side. |
| **Free-memory gate** | `takes()` requires **both** `memory_total - memory_in_use >= more` **and** `given_to(worker) + more <= memory_total * ratio` (unless overcommit is disabled). | Requests with unrealistic memory limits fail fast with `NoRoom` from the cluster leader. |
| **Worker scoring** | `pick()` chooses the candidate with the lowest `given / total` fraction using exact `u128` cross-multiplication `(a * y).cmp(&(b * x))`, breaking ties by cluster taken order. | No custom bin-packing client-side; Virtax balances pods across workers deterministically. |
| **Pinning preference** | `MadeFrom { point, disks }` checks `pin::pinned_read_by(state, from.point, from.disks)`. If any roomy worker holds all pinned layers (`pin::holds`), placement restricts selection strictly to holding workers; otherwise it falls back to all roomy workers. | `CaptureAndPinPoint` pins warm Points across all workers (`PinOn: nil`) so sub-second clones stay local and avoid pool fetches. |
| **Volume locality** | `where_held(disks)` takes priority: if a disk is held by `holder` and `holder` fits, the VM starts on `holder`; otherwise placement returns `Placing::Waits("it waits for its disk <vol> to be let go by <holder>")`. If unheld and `where_open(disks)` fits (with no explicit `on`), it prefers the worker where the disk is open. | `EmptyDir` data disks are created per pod and deleted cleanly in `DeletePod` so volumes never pin stale nodes across pod recreations. |
| **Connected networks** | Any `NetDevice` with `scope.is_some()` escalates `Need.reach` from `Reach::Anywhere` to `Reach::Fabric`, restricting candidates to workers with a fabric endpoint whose session is up. | `virtax.dev/network` passes the chosen network ID directly; fabric-connected refusal reasons surface verbatim. |
| **Architecture & interrupt controller** | From rules 8+, `Need.needs` checks worker `Has` against machine `Needs`. Mismatches return `NoRoom` naming `worker` and lacking feature. | `vx-kubelet` pins `ARCHITECTURE_X86_64` for all pod microVMs. |
| **Pin semantics (`pin.rs`)** | `Keepers::All(Some(arch))` keeps the artifact on every worker of matching architecture (including workers that join later); `Keepers::Named(names)` pins to a sorted, deduplicated subset. Pinning rejects unready artifacts (`NotReady`), wrong-architecture workers (`WorkerOtherArchitecture`), or insufficient local room (`room_for`). | `Point.Pin` is only issued after `Point.Ready == true` (or inside `CaptureAndPinPoint`), and evicted cache entries call `Point.Unpin` asynchronously. |

---

## 2. CoW Layer Depth Limits

- `vx-k8s` enforces `DefaultMaxLayerDepth = 8` (matching `internal/annotations.DefaultMaxLayerDepth` and `internal/mockvirtax.DefaultMaxLayerDepth`).
- Before a `virtax.dev/fork-from` chain or cached Point exceeds `maxLayerDepth`, `provider.flattenTemplate` performs a fresh cold OCI boot, captures a depth-1 Point, removes the temporary seed VM, and repoints the cache entry.
- Note on upstream `v0.1.19`: `worker/storage/src/config.rs` exposes storage engine queue/chunk/timeout constants (`QUEUES = 4`, `CONNECTIONS = 4`, `TIMEOUT = 30s`, chunk multiple of `4096`), rather than a single global literal depth cap constant in that file; keeping `DefaultMaxLayerDepth = 8` configurable via `--max-layer-depth` and `virtax.dev/max-layer-depth` guards clone latency and read amplification cleanly.

---

## 3. eBPF Data Plane & Per-Pod Egress Contract

Sources:
- `boxd-sh/virtax@v0.1.19/worker/ebpf/src/maps.rs`
- `boxd-sh/virtax@v0.1.19/worker/ebpf/src/egress.rs`
- `boxd-sh/virtax@v0.1.19/worker/network/maps/src/lib.rs`
- `boxd-sh/virtax@v0.1.19/worker/network/src/entries.rs`
- `boxd-sh/virtax@v0.1.19/control/api/proto/virtax/control/network.proto`
- `boxd-sh/virtax@v0.1.19/control/api/proto/virtax/control/machine.proto`

### 3.1 Pinned BPF Map Layout & Encapsulation

- Network encapsulation: `GENEVE_PORT = 6082`, `VXLAN_PORT = 4789`, `MTU = 1450`, `LARGEST_SEGMENT = 1410`.
- Key pinned maps:
  - Per-machine identity & routing: `VIRTAX_NETS`, `VIRTAX_TAPS`, `VIRTAX_EGRESS`, `VIRTAX_SEEN` (and fabric-scoped `VIRTAX_SNETS`, `VIRTAX_STAPS`, `VIRTAX_SEGRESS`, `VIRTAX_SSEEN`, `VIRTAX_SCOPES`, `VIRTAX_RANGES`).
  - Stateful flow tracking: `VIRTAX_FLOWS` (ingress return path), `VIRTAX_ANSWERS` (direct worker reply), `VIRTAX_OPENED`, `VIRTAX_LEFT` (post-migration tail window `CLOSING = 120s`), `VIRTAX_BY_NODES` (`TAIL = 120s` after both FINs/RST).
  - Host & service metadata: `VIRTAX_HOSTS`, `VIRTAX_UNDER`, `VIRTAX_SERVICES`, `VIRTAX_NODES`, `VIRTAX_WIDE`, `VIRTAX_CONFIG`, `VIRTAX_TRACE`.
  - Drop counters (`PerCpuArray<u64>`, `reason::MOST = 32`): includes `reason::EGRESS = 9` and `reason::NOT_HANDED_ACROSS = 30` (hairpin rejected by egress).
- Limits: `MOST_RULES = 32`, `MOST_NAME_SERVERS = 4`, `MOST_SPANS = 32`.

### 3.2 Critical Egress Rule Semantics (Prevented Security Bug)

Inspecting `worker/ebpf/src/egress.rs` and `worker/network/src/entries.rs` revealed two critical invariants:

1. **Absent map entry fails closed:** `allows(None, _)` returns `false`, so packets never escape before a machine's egress map entry is installed.
2. **Fallthrough on `verdict::RULES` is default-ALLOW, and empty `Rules{}` is NOT deny-all:**
   ```rust
   fn first_match(egress: &Egress, leaving: &Leaving) -> bool {
       let mut at = 0;
       while at < MOST_RULES && at < count {
           if matches(&egress.rules[at], leaving) {
               return rule.allow != 0;
           }
           at += 1;
       }
       true // default-allow fallthrough!
   }
   ```
   And `entries.rs::egress()` translates `Egress::Rules(vec![])` into `verdict::RULES` with `count = 0` (which lets **all** traffic out!). Meanwhile, the protobuf `virtax.machine.Egress` only exposes:
   ```protobuf
   oneof egress {
     bool everything = 1;
     Rules rules = 2;
   }
   ```
   There is no `nothing` field in the `v0.1.19` proto.

**Therefore `vx-k8s` encodes `virtax.dev/egress` as follows:**
- `virtax.dev/egress: "none"` → `Egress_Rules` with **1 rule**: `Rule{Action: ACTION_DENY, To: "0.0.0.0/0"}` (explicit deny-all, verified against `flatten()` where omitted `ports` expands to `0..=65535` and omitted `protocol` maps to `protocol::ANY`).
- `virtax.dev/egress: "cidr1,cidr2,..."` → `ACTION_ALLOW` for each validated IPv4 CIDR/IP (bare IPs normalized to `/32`), **followed by a trailing `Rule{Action: ACTION_DENY, To: "0.0.0.0/0"}`** (omitted only when `0.0.0.0/0` is already in the allowlist).
- Because the trailing catch-all deny consumes 1 of the `MOST_RULES = 32` eBPF slots, allowlists without `0.0.0.0/0` are capped at **31 allow entries** (32 total rules); 32 non-default allow entries (33 total) or 33+ entries are rejected during annotation validation.
- All eBPF addresses are IPv4 (`Address = [u8; 4]`), so IPv6 CIDRs are rejected with an explicit diagnostic rather than failing silently.
- Dynamic updates (not initial creation) use `Machine.Egress(EgressRequest { machine, net, egress })`. Initial creation attaches `Egress` directly on `NetDevice.egress`. `control/network.proto` manages network lifecycle/ranges/extern connectivity, not per-pod rules.

---

## 4. `virtax-init` Guest Services & `after-start-from-point`

Sources:
- `boxd-sh/virtax@v0.1.19/guest/init/src/services.rs`
- `boxd-sh/virtax@v0.1.19/guest/init/src/environment.rs`
- `boxd-sh/virtax@v0.1.19/guest/init/src/comeback.rs`
- `boxd-sh/virtax@v0.1.19/guest/init/src/afresh.rs`

- **Service directories & manifests:** manifests live at `/virtax/services/<name>.json` (`{ "command": [...], "hooks": ["before-capture" | "after-start-from-point" | "after-wake"] }`); binaries live under `/virtax/services/<name>/`; sockets are created at `/run/virtax/services/<name>.sock` and passed as the final CLI argument.
- **Name & path confinement:** service names must match `[A-Za-z0-9._-]+` (excluding `.` and `..`); command paths cannot escape `/virtax/services/<name>/`.
- **Environment isolation:** guest services start with `env_clear()` and only `PATH` set. Workload commands (`environment.rs::of_the_command`) receive standard `PATH`, `HOME`, `TERM=xterm`, then machine env vars, then forced overrides `HOSTNAME=<host>` and `container=docker` (plus `XDG_RUNTIME_DIR` for non-root UIDs).
- **Hook execution & timeouts:** `Services::told(moment)` calls `virtax.init.Guest/Hook` concurrently across subscribed services with `HOOK_WAIT = 5s`. `STOP_GRACE = 5s`. Crashed services restart with exponential backoff `1s -> 30s` (reset after `60s` steady uptime).
- **Wiring from `vx-k8s`:** `FromOci.Inside.Services` attaches:
  ```go
  &machinepb.UsesService{
      Service: p.cfg.GuestServiceName, // default "vx-k8s-guest"
      Config:  &downwardAPIJSON,
  }
  ```
  where `downwardAPIJSON` serializes `podNamespace`, `podName`, `podUid`, `hostname`, `nodeName`, `labels`, and `annotations` (matching `internal/guestservice.PodMetadata`). `Config.DisableGuestService` opts out for bare images that do not bake the `vx-k8s-guest` manifest.
- **Restore & clock resync (`comeback.rs`):** loads `/virtax/kernel/virtax_guest.ko` (or `/kernel/virtax_guest.ko`) and listens for real-time signal `40` to log `/sys/kernel/virtax/restored`.
- **Cache invalidation (`afresh.rs`):** on manifest `ENOENT`, `virtax-init` executes `posix_fadvise(POSIX_FADV_DONTNEED)`, `BLKFLSBUF` on the backing block device, and writes `"2"` (then `"3"`) to `/proc/sys/vm/drop_caches`.

---

## 5. Secrets (`EnvValue_Secret` / `sto_*`) & Guest Filesystem (`Fs.Write`)

Sources:
- `boxd-sh/virtax@v0.1.19/control/api/proto/virtax/control/secret.proto`
- `boxd-sh/virtax@v0.1.19/control/api/proto/virtax/control/fs.proto`
- `boxd-sh/virtax@v0.1.19/guest/init/src/files.rs`
- `api/gen/virtax/machine/model.pb.go`

### 5.1 Write-Only Secret Stores

- `virtax.control.secret.Secret` never returns secret values over gRPC: `Get` and `List` return `SecretSeen { store, name, set, used_by }`.
- `Environment.env` maps variable names to `EnvValue`:
  - `EnvValue_Value { value: string }` for plaintext values (including resolved K8s `ConfigMap`/`Secret`/Downward API values).
  - `EnvValue_Secret { secret: &SecretRef{Store: "sto_...", Name: "..."} }` for native Virtax write-only secrets.
- `vx-k8s` maps any container env value (direct or resolved from a K8s `SecretKeyRef`) prefixed with `Config.SecretStorePrefix` (default `"virtax-secret:"`, format `"virtax-secret:<store>/<key>"`) directly onto `EnvValue_Secret`, keeping sensitive values out of pod manifests and gRPC logs.

### 5.2 `Fs.Write` Wire Contract

- `rpc Write(stream WriteRequest) returns (Entry)` is a **client-streaming** RPC where `WriteRequest.request` is `oneof { WriteStart start = 1; Chunk chunk = 2; }`.
- Callers **must** send `WriteStart { machine, path, optional mode, optional size, optional user }` as the first frame, followed by zero or more `Chunk { bytes }` frames, then `CloseAndRecv()`.
- `guest/init/src/files.rs::not_begun()` rejects writes before the machine has started (`PHASE_RUNNING`), so `vx-k8s` projects `ConfigMap` and `Secret` volume files immediately after the microVM reaches `PHASE_RUNNING` (cleaning up the VM and disks if projection fails).
- Every projected path is sanitized with `path.Clean`, required to be absolute, and checked to contain zero `..` traversal components (both in `vx-k8s` and in `mockvirtax`).

### 5.3 `Machine.Remove` & Ephemeral Disks

- Per `control/api/proto/virtax/control/machine.proto`, `RemoveAnswer.left` returns block disks that stay behind after machine deletion (boot disk first).
- `vx-k8s` tracks both the root boot disk (`bootDiskID`) and every provisioned `EmptyDir` data disk (`extraDiskIDs`), explicitly removing them via `Disk.Remove` during `DeletePod` and failure rollback paths (tolerating `NotFound` and `FailedPrecondition` for frozen Point-backed disks).

---

## 6. Virtual-Kubelet `v1.14.1` Kubelet HTTP API Wiring

Source: `github.com/virtual-kubelet/virtual-kubelet@v1.14.1/node/api/{server,logs,exec,stats,metrics,pods}.go`.

Exact verified handler types:
- `PodHandlerConfig`:
  - `RunInContainer ContainerExecHandlerFunc` — `func(ctx context.Context, namespace, podName, containerName string, cmd []string, attach api.AttachIO) error`
  - `GetContainerLogs ContainerLogsHandlerFunc` — `func(ctx context.Context, namespace, podName, containerName string, opts api.ContainerLogOpts) (io.ReadCloser, error)`
  - `GetPods / GetPodsFromKubernetes PodListerFunc` — `func(context.Context) ([]*v1.Pod, error)`
  - `GetStatsSummary PodStatsSummaryHandlerFunc` — `func(context.Context) (*statsv1alpha1.Summary, error)`
  - `GetMetricsResource PodMetricsResourceHandlerFunc` — `func(context.Context) ([]*dto.MetricFamily, error)`
- `api.AttachPodRoutes(cfg PodHandlerConfig, mux api.ServeMux, debug bool)` registers:
  - `/runningpods/` (GET, when `debug == true`)
  - `/pods` (GET)
  - `/containerLogs/{namespace}/{pod}/{container}` (GET)
  - `/exec/{namespace}/{pod}/{container}` (POST, GET — SPDY/WebSocket via `remotecommand.ServeExec`)
  - `/attach/{namespace}/{pod}/{container}` (POST, GET)
  - `/portForward/{namespace}/{pod}` (POST, GET)
  - `/stats/summary` and `/stats/summary/` (GET — JSON `statsv1alpha1.Summary`)
  - `/metrics/resource` and `/metrics/resource/` (GET — Prometheus text format)

### Streaming & Timeout Details

- **Zero-buffer streaming:** `GetContainerLogs` uses `io.Pipe` for **both** `Follow=true` and `Follow=false`, canceling the gRPC `Inside.Logs` stream immediately when the HTTP client disconnects or closes the reader. `RunInContainer` calls `virtax.Client.ExecStream` directly without buffering stdout/stderr or stdin into heap slices.
- **HTTP timeouts:** `StartKubeletServer` sets `ReadHeaderTimeout: 5s`, `IdleTimeout: 120s`, and `MaxHeaderBytes: 1 MiB` (Slowloris defense) while leaving `ReadTimeout` and `WriteTimeout` at `0` so long-lived `follow=true` log tails and interactive `exec` streams are never severed mid-session.
- **Upstream note (`server.go:81-82`):** `virtual-kubelet@v1.14.1` swaps `StreamCreationTimeout` and `StreamIdleTimeout` when wiring `HandlePortForward`. `vx-k8s` configures explicit non-zero values for both (`StreamCreationTimeout = 30s`, `StreamIdleTimeout = 4h`).
- **TLS / mTLS:** supports `--kubelet-cert` + `--kubelet-key` (TLS 1.2+) and optional `--kubelet-client-ca` (`tls.RequireAndVerifyClientCert`) on `--kubelet-port` (default `10250`), matching `Node.Status.DaemonEndpoints.KubeletEndpoint.Port`.
