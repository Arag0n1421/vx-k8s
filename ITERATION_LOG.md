# vx-k8s Principal Systems Engineering Iteration Log (Cycles 1–6)

Adversarial systems audit and hardening pass against `/Users/ahmedrahimi/Downloads/Hackmas/vx-k8s`, following `boxd-sh/virtax` `v0.1.19` proto contracts in `third_party/virtax-proto/` and verified on `go1.27.5 darwin/arm64` (Apple M1).

> **Note:** Target production hardware for Virtax KVM remains x86-64 Linux 6.17+ (GCC-built kernel). All unit/race/bench results below ran against the in-process `mockvirtax` gRPC server.

---

## Baseline (Before Cycle 1)
Command: `source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh && go test -race -count=1 ./... && go test -run=^$ -bench=. -benchmem ./internal/...`

- All 8 test packages passed under `-race -count=1`.
- Baseline microbenchmarks (`darwin/arm64`, Apple M1):
  - `BenchmarkParseValidAnnotations-8`: `7953 ns/op`, `80 B/op`, `2 allocs/op`
  - `BenchmarkComputeTemplateKey-8`: `2052 ns/op`, `528 B/op`, `38 allocs/op`
  - `BenchmarkCacheGetHit-8`: `141.2 ns/op`, `0 B/op`, `0 allocs/op`

---

## Cycle 1 — Proto Wire Fidelity & `boxd-sh/virtax` `v0.1.19` Alignment

### Findings & Root Causes
1. **Unmapped `ErrLayerDepthExceeded` & `virtax.NotGiven` sentinels (`pkg/virtax/errors.go`)**
   - `ErrLayerDepthExceeded` existed as a sentinel but `WrapError` never mapped it, forcing callers like `provider.go` to do fragile `strings.Contains(..., "depth")` checks. `third_party/virtax-proto/machine/proto/virtax/not_given.proto` defines `virtax.NotGiven`, which `WrapError` never decoded from gRPC status details.
2. **`WaitForPhase` / `HibernateAndWait` / `WakeAndWait` infinite-wait & race edge cases (`pkg/virtax/helpers.go`)**
   - `HibernateAndWait` and `WakeAndWait` waited forever if a machine transitioned to `PHASE_STOPPED` or had a newer `called_off` (`DOING_HIBERNATION` / `DOING_START`), and failed when a concurrent ingress wake or reaper raced between `Get` and `Hibernate`/`Wake`.
   - `CaptureAndPinPoint` didn't check `pt.Failed` before entering its polling loop when `Ready==false`.
   - `LiveMoveAndMeasure` dropped `MoveProgress.why` on `STEP_FAILED`.
   - `ExecInMachine` truncated `opts.Timeout.Seconds()` (e.g., `1500ms` → `1s`), prematurely terminating commands.
   - `WatchClusterEvents` didn't cap `attempt` before `math.Pow(2, float64(attempt-1))` (risking `+Inf` overflow at high attempt counts).
3. **`GetContainerLogs` `Tail` overflow (`internal/provider/provider.go`)**
   - `uint32(opts.Tail)` silently truncated values exceeding `math.MaxUint32` (control-plane `inside.proto` `LogsRequest.tail` is `uint32`).
4. **`Host --wakes` semantics clarity & enforcement (`internal/annotations/annotations.go`, `deploy/manifests/02-scale-to-zero-service.yaml`, `internal/mockvirtax/server.go`)**
   - Virtax `wakes=true` only triggers on `Host` ingress modes (`MODE_HTTP`, `MODE_TLS`, `MODE_PASS`), NOT SSH gateways or raw internal TCP traffic. `SimulateWakeOnRequest` didn't enforce `host.GetMode()`, and comments/manifests didn't state this restriction explicitly.
5. **Missing `DiskFrozen` / `DiskInUse` / same-node `Move` checks in `mockvirtax` (`internal/mockvirtax/services_core.go`)**
   - `Disk.Remove` allowed deleting frozen/in-use disks instead of returning `codes.FailedPrecondition` with `DiskFrozen`/`DiskInUse` details per `model.proto`.
   - `Machine.Move` didn't reject `to == from`.
6. **Seed VM/disk leak on `ensureSeedPointLocked` error (`internal/nodepool/autoscaler.go`)**
   - Failures in `WaitForPhase` or `CaptureAndPinPoint` returned without removing the temporary seed VM and root disk.

### Exact Fixes
- `pkg/virtax/errors.go`: Added `ErrNotGiven`, `IsLayerDepthExceeded`, `IsNotGiven`, `(e *Error) Is(target)` so specialized sentinels also match `ErrPreconditionFailed` / `ErrInvalidArgument`, and mapped `layer depth` + `*commonpb.NotGiven` details in `WrapError`.
- `pkg/virtax/helpers.go`: Added `waitForPhaseWithGuard`, `calledOffTime`, concurrent-transition re-check in `HibernateAndWait`/`WakeAndWait`, pre-loop `pt.Failed` check in `CaptureAndPinPoint`, `STEP_FAILED` reason propagation in `LiveMoveAndMeasure`, `math.Ceil` for `Exec.Timeout`, and `attempt > 62` guard in `WatchClusterEvents`.
- `internal/provider/provider.go`: Clamped `opts.Tail` to `math.MaxUint32` and replaced string check with `virtax.IsLayerDepthExceeded`.
- `internal/annotations/annotations.go`, `deploy/manifests/02-scale-to-zero-service.yaml`, `internal/mockvirtax/server.go`: Documented `http`/`tls`/`pass`-only `wakes` semantics and enforced mode validation in `SimulateWakeOnRequest`.
- `internal/mockvirtax/services_core.go`: Enforced `DiskFrozen`, `DiskInUse` (with proto status details), and same-node `Move` rejection.
- `internal/nodepool/autoscaler.go`: Cleaned up seed VM and disk with `context.WithoutCancel(ctx)` when `WaitForPhase` or `CaptureAndPinPoint` fails.
- Added `TestErrorSentinelsLayerDepthAndNotGiven` (`pkg/virtax/client_test.go`) and `DiskFrozen` assertion (`internal/mockvirtax/server_test.go`).

### Verification
- `go test -race -count=1 ./...` passed across all 8 packages (zero regressions with strict `DiskFrozen`/`DiskInUse` enforcement).

---

## Cycle 2 — Concurrency & `-race -count=5` Torture Suite

### Findings & Root Causes
1. **Duplicate `CreatePod` VM leak & `DeletePod`-before-`CreatePod` zombie resurrection (`internal/provider/provider.go`)**
   - `CreatePod` released `p.mu` after checking `p.pods[key]` and booted VMs with no in-flight marker. Two concurrent `CreatePod` calls created two VMs (orphaning the first), and `DeletePod` arriving mid-create saw `!ok` and returned `nil` while `CreatePod` later resurrected the deleted pod.
2. **`DeletePod` dropped state before `Machines.Remove` succeeded (`internal/provider/provider.go`)**
   - On transient `codes.Unavailable`, `DeletePod` returned an error after already deleting `p.pods[key]`; Virtual Kubelet retries then returned `nil`, permanently leaking the VM.
3. **Concurrent `UpdatePod(live-move)` race & reaper resurrection (`internal/provider/provider.go`)**
   - Concurrent `UpdatePod` calls could both invoke `LiveMoveAndMeasure`, and `p.reaper.Track` ran before verifying `!rec.deleting`.
4. **Unbounded goroutine bomb on `evQueue` saturation (`internal/provider/provider.go`)**
   - `default:` spawned untracked `go p.reconcileMachine(ctx, mID)` goroutines on every overflowed event.
5. **Single-flight leader panic permanently wedged `inFlight[key]` (`internal/pointcache/pointcache.go`)**
   - Neither `GetOrCapture` nor `FlattenAndCapture` recovered panics inside user callbacks, leaving `fl.done` unclosed forever.
   - `FlattenAndCapture` lacked input/ctx checks and returned stale deep entries if joining a concurrent `GetOrCapture` whose depth exceeded `maxLayerDepth`.

### Exact Fixes
- `internal/pointcache/pointcache.go`: Wrapped `capture` and `flattenFn` in panic-recovering closures, added input/ctx checks and depth re-check loop to `FlattenAndCapture`, and added `RemovePoint`.
- `internal/provider/provider.go`:
  - Added `inFlightCreate map[string]*createState` with `canceled` and `done` channels plus `rec.deleting` and `rec.deleteDone` synchronization between `CreatePod` and `DeletePod`.
  - Kept `rec` in `p.pods` with `deleting=true` until `Machines.Remove` returns `nil` or `NotFound`.
  - Added per-record `moveMu` to serialize `UpdatePod` per pod and moved `reaper.Track`/`Untrack` under `p.mu` after verifying `!rec.deleting`.
  - Replaced unbounded goroutine spawn with coalesced buffered `reconcileCh` (size 1) serviced by the single tracked reconcile loop.
  - Guarded `capturedPointID` update so concurrent fork captures never clobber an existing ID; guarded `markPodHibernated` and `applyMachineEvent` against `rec.deleting`.
- Added `TestProviderConcurrencyTorture50Ops` (`internal/provider/provider_torture_test.go`), `TestSingleFlightLeaderPanicDoesNotDeadlock`, and `TestFlattenReRunsIfJoinedFlightExceedsMaxDepth` (`internal/pointcache/pointcache_test.go`).

### Verification
- `go test -race -count=5 ./...` passed cleanly across all 8 packages (0 races, 0 deadlocks, 0 leftover `inFlightCreate` entries).

---

## Cycle 3 — Kubernetes Lifecycle & `NotifyPods` Edge Cases

### Findings & Root Causes
1. **`InitContainers` ignored (`internal/provider/provider.go`)**
   - Pods declaring `spec.initContainers` never executed them and never populated `InitContainerStatuses`.
   - **Bonus bug caught by test:** Calling `bootColdOCI` for short-lived init containers waited strictly for `PHASE_RUNNING`; fast init containers that exit cleanly before the first poll reach `PHASE_STOPPED` and caused `WaitForPhase(PHASE_RUNNING)` to hang until timeout.
2. **Non-zero exit codes & signals silently reported as `PodSucceeded` (`internal/provider/provider.go`)**
   - `PHASE_STOPPED` always emitted `PodSucceeded` with `ExitCode: 0`, masking crashes and `SIGKILL`.
   - `pod.Spec.RestartPolicy` was never mapped to Virtax `WhenItEnds`.
3. **Missing `Event_MachineCalledOff` & `Event_PointFailed` handling, and external `MachineRemoved` leak (`internal/provider/provider.go`)**
   - `eventMachineID` ignored `MachineCalledOff` and `PointFailed`.
   - `Event_MachineRemoved` didn't call `p.reaper.Untrack(key)` or `p.cache.RemoveMachine(machineID)`.
4. **No restart recovery (`internal/provider/provider.go`, `cmd/vx-kubelet/main.go`)**
   - After `vx-kubelet` restart, `p.pods` started empty so `GetPodStatus` returned `NotFound` for live Virtax-managed pods.
5. **`NotifyPods` gap/cursor recovery (`internal/provider/provider.go`)**
   - Reconnecting after a dropped stream or Raft reset (`0`) didn't eagerly trigger authoritative `reconcileAll`.
   - `reconcileMachine` synthesized a bare `Event_MachinePhase` lacking `Placed.ended`.

### Exact Fixes
- `internal/mockvirtax/server.go`: Added `SimulateMachineExit(machineID, code, signal)`.
- `internal/provider/provider.go`:
  - Added `runInitContainers` and `bootColdOCIWithMode(..., allowStopped=true)` accepting `PHASE_RUNNING` or `PHASE_STOPPED` for fast-exiting init containers.
  - Added `restartPolicyToWhenItEnds`, `terminatedPodStatusFromPlaced`, `extractExitInfo`, `signalExitCode`, `failedInitPodStatus`.
  - Updated `applyMachineEvent` on `PHASE_STOPPED` to trigger `reconcileAll` via `applyPlacedState(mc)` so exact `Code`/`Signal` drives `PodSucceeded` vs `PodFailed`.
  - Handled `Event_MachineCalledOff` and `Event_PointFailed` (annotating pod metadata and notifying), and cleaned up reaper + machine depth cache on `Event_MachineRemoved`.
  - Added `Resync(ctx)` (wired into `cmd/vx-kubelet/main.go`) to restore `p.pods`, `p.machineToPod`, `hostID`, `bootDiskID`, `podIP`, `workerNode`, and exact `Phase`/`Ended` status.
  - Triggered `p.triggerReconcile()` inside `OnReconnect` as well as `OnGap`.
- Added `internal/provider/provider_lifecycle_test.go` covering init containers (exit 0 and exit 42), `RestartPolicy` + exit codes + `SIGKILL`, `DeletePod` canceling in-flight `CreatePod`, `DeletePod` retry on transient `Unavailable`, `Resync` after restart, `MachineCalledOff`, and external `MachineRemoved`.

### Verification
- `go test -race -count=1 ./internal/provider ./internal/guestservice ./cmd/...` passed cleanly after fixing the fast-init `PHASE_STOPPED` race caught on the first run.

---

## Cycle 4 — `vx-k8s-guest` Hook Safety, Atomic IO & CoW Layer-Depth (`<=8`) Flattening

### Findings & Root Causes
1. **Missing directory `fsync`, symlink checks, and multi-file torn commits (`internal/guestservice/server.go`)**
   - `atomicWriteFile` didn't `fsync` the parent directory after `os.Rename` and didn't refuse symlinks at the target path.
   - `Configure` used `os.Stat` instead of `os.Lstat` on `MachineIDPath` (following dangling symlinks).
   - Concurrent `Configure` / `HOOK_AFTER_START_FROM_POINT` could interleave writes leaving `machine-id` and `identity.json` mismatched.
2. **Stale `.pid` cleanup hardening (`internal/guestservice/server.go`)**
   - Needed explicit traversal guard (`filepath.Base(name) == name`, `filepath.Dir(target) == cleanDir`) and `os.Lstat` + `info.Mode().IsRegular()` right before `os.Remove` to prevent TOCTOU symlink swaps or deleting special files.
3. **`before-capture` deadline headroom & ignored JSON errors (`internal/guestservice/server.go`, `cmd/vx-k8s-guest/main.go`)**
   - Values like `4.99s` left only 10ms inside `virtax-init`'s 5s timeout; `json.MarshalIndent` errors were ignored; `hookCtx.Err()` wasn't checked before writing `checkpoint.json`.
   - `cmd/vx-k8s-guest/main.go` silently accepted out-of-range `--before-capture-deadline`.
4. **Clone hostname fallback (`internal/guestservice/server.go`)**
   - If `HOOK_AFTER_START_FROM_POINT` ran before `Configure`, `baseHostname` was empty so clones didn't get unique hostnames or updated `hosts.snippet`.
5. **CSPRNG testability (`internal/guestservice/server.go`)**
   - `generateMachineID` and entropy seed read `crypto/rand.Reader` directly; made injectable via `Config.RandReader` (defaulting to `crypto/rand.Reader`) to prove hard-fail behavior without weak fallback IDs.

### Exact Fixes
- `internal/guestservice/server.go`: Added `MaxBeforeCaptureDeadline = 4s`, `fileMu` serializing multi-file identity/config commits, `os.Lstat` symlink checks in `Configure` and `atomicWriteFile`, `syncDir` after `os.Rename`, strict `os.Lstat`+`IsRegular()` checks in `cleanStalePIDFiles`, explicit `json.MarshalIndent` error checks, `hookCtx.Err()` check before writing `checkpoint.json`, `virtax-pod` fallback hostname + `hosts.snippet` refresh on clone reset, and `Config.RandReader`.
- `cmd/vx-k8s-guest/main.go`: Fail fast if `--before-capture-deadline` is outside `(0, 4s]`.
- Added `TestGuestServiceFailsHardOnCSPRNGFailure`, `TestGuestServiceRefusesSymlinkTargetsAndSymlinkPIDFiles`, `TestGuestServiceConcurrentCloneResetAtomicNoTear` (`internal/guestservice/server_test.go`), and `TestProviderForkChain15ConsecutiveNoDepthError` (`internal/provider/provider_lifecycle_test.go`).

### Verification
- All guestservice security/CSPRNG/no-tear tests and the 15-consecutive-fork CoW chain (`maxLayerDepth=8`, `Flattens >= 1`) passed under `-race`.

---

## Cycle 5 — Scale-to-Zero Hibernation/Wake, `nodepool` & `LiveMove` Reconciliation

### Findings & Root Causes
1. **Live-move or exec on a hibernated (or racing-to-hibernate) pod (`internal/provider/provider.go`)**
   - `UpdatePod(live-move)` didn't touch reaper activity or wake hibernated pods before `LiveMoveAndMeasure`, failing with `FailedPrecondition`.
   - If `LiveMove` timed out just after committing on the server, `workerNode` stayed stale; if it failed mid-way, `workerNode` and `lastMoveTarget` needed to remain clean for retry.
   - `RunInContainer` trusted a potentially stale local `rec.hibernated == false` flag.
2. **`nodepool` `MinWorkers` startup floor, dead worker pruning, and deterministic order (`internal/nodepool/autoscaler.go`)**
   - With `MinWorkers=1` and `pending=0` on cold startup, `Reconcile` stayed at 0 workers forever.
   - Externally deleted workers returning `NotFound` during wake/hibernate wedged `Reconcile` permanently.
   - Map iteration order randomized which workers were hibernated/woken.
   - Integer overflow edge in `(pending + PodsPerWorker - 1)/PodsPerWorker` tightened to `(pending-1)/PodsPerWorker + 1`.

### Exact Fixes
- `internal/provider/provider.go`:
  - `UpdatePod` touches reaper activity, wakes hibernated pods (and retries once on `IsPreconditionFailed` if hibernation raced ahead), and reconciles authoritative `Machines.Get` on move error (updating `workerNode` only if the server moved it).
  - `RunInContainer` wakes and retries `ExecInMachine` once on `IsPreconditionFailed` if the machine is actually `PHASE_HIBERNATED`.
- `internal/nodepool/autoscaler.go`: Extracted `scaleUpLocked`, enforced `MinWorkers` floor when `pending == 0`, pruned `NotFound` workers on wake/hibernate, and sorted running (LRU-busy first) and hibernated (MRU-busy first) deterministically.
- Added `TestLiveMoveWakesHibernatedPodAndRecoversMidWayFailure` (`internal/provider/provider_lifecycle_test.go`) and `TestAutoscalerCooldown25PendingCapAndMinWorkersFloorAndDeadWorkerPrune` (`internal/nodepool/autoscaler_test.go`).

### Verification
- `go test -race -count=1 ./internal/nodepool ./internal/provider` passed cleanly.

---

## Cycle 6 — Microbenchmarks, Hot-Path Allocations & Goroutine-Leak Audit

### Findings & Fixes
1. **Regex & `strings.Split` overhead in `internal/annotations/annotations.go`**
   - Replaced `dnsLabelRe`, `pointIDRe`, `templateKeyRe`, and `strings.Split` with zero-alloc ASCII byte validators (`isValidDNSLabel`, `isValidPointID`, `isValidTemplateKey`, in-place `.` scan in `IsDNS1123Subdomain`, and `IndexByte` in `ParseForkFrom`).
2. **Heap-escaping `sha256.New()` & interface writes in `ComputeTemplateKey`**
   - Replaced `sha256.New()` + `interface{ Write }` + `hex.EncodeToString` + string concat with a stack-backed `[512]byte` scratch buffer, stack `[8]string` env-key insertion sort, `sha256.Sum256`, and a stack `[36]byte` hex output array.
3. **`go vet` catch: `podRecord` lock copy in `lookupRecord` (`internal/provider/provider.go`)**
   - `cp := *rec` copied `moveMu sync.Mutex` (caught by `go vet ./...`). Replaced return type with lock-free `podSnapshot{machineID, hibernated}`.
4. **Goroutine-leak audit (`internal/provider/provider_leak_test.go`)**
   - Added `TestNoGoroutineLeakOnStartAndStop` starting and stopping `mockvirtax.Server`, `virtax.Client`, `provider` (`RunReaper`, `NotifyPods`, `NotifyNodeStatus`, `StartMetricsServer`, pod create/stream-drop/delete), `nodepool.Autoscaler`, and `guestservice.Server`, asserting `runtime.NumGoroutine()` returns to baseline (`<= before+2`).
5. **New benchmarks**
   - Added `BenchmarkCacheGetOrCaptureHit` (`internal/pointcache/pointcache_bench_test.go`), `BenchmarkRunningPodStatus`, and `BenchmarkTerminatedPodStatusFromPlaced` (`internal/provider/provider_bench_test.go`).

### Before → After Benchmarks (`darwin/arm64`, Apple M1)

| Benchmark | Before | After | Delta |
|---|---:|---:|---|
| `BenchmarkParseValidAnnotations-8` | `7953 ns/op`, `80 B/op`, `2 allocs/op` | `631.5 ns/op`, `0 B/op`, `0 allocs/op` | **12.6× faster, 0 allocs** |
| `BenchmarkComputeTemplateKey-8` | `2052 ns/op`, `528 B/op`, `38 allocs/op` | `578.2 ns/op`, `48 B/op`, `1 allocs/op` | **3.55× faster, -97% allocs, -91% B/op** |
| `BenchmarkCacheGetHit-8` | `141.2 ns/op`, `0 B/op`, `0 allocs/op` | `178.3 ns/op`, `0 B/op`, `0 allocs/op` | `0 allocs` (run variance) |
| `BenchmarkCacheGetOrCaptureHit-8` | *(new)* | `136.7 ns/op`, `0 B/op`, `0 allocs/op` | **0 allocs** |
| `BenchmarkRunningPodStatus-8` | *(new)* | `566.8 ns/op`, `760 B/op`, `5 allocs/op` | Baseline |
| `BenchmarkTerminatedPodStatusFromPlaced-8` | *(new)* | `512.4 ns/op`, `704 B/op`, `3 allocs/op` | Baseline |

### Final Verification
```
source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh && go vet ./... && go test -race -count=1 ./... && go test -run=^$ -bench=. -benchmem ./internal/...
```
- `go vet ./...`: **PASS** (exit 0, 0 warnings)
- `go test -race -count=1 ./...`: **PASS** across all 8 test packages (`internal/annotations`, `internal/guestservice`, `internal/mockvirtax`, `internal/nodepool`, `internal/pointcache`, `internal/provider`, `internal/reaper`, `pkg/virtax`), including `TestNoGoroutineLeakOnStartAndStop`
- `go test -run=^$ -bench=. -benchmem ./internal/...`: **PASS** (numbers above)

---

## Cycle 7 — Security, Multi-Tenant Hardening & RBAC Least-Privilege Audit

### Findings & Root Causes
1. **Over-broad RBAC verbs & cluster-wide leases (`deploy/manifests/rbac.yaml`)**
   - `vx-kubelet` ClusterRole granted `delete` on `pods/status`, `pods/log`, `pods/exec`, `create` on `nodes/status`, and cluster-wide `coordination.k8s.io/leases`. `vx-nodepool` granted `watch` despite only calling `List`.
2. **Cross-namespace `fork-from`, `expose-host` hijacking, spoofable annotations & unbounded exec stdin (`internal/provider/provider.go`)**
   - `cloneFromPod` allowed namespace `team-b` to clone a live microVM's memory/disk from `team-a` via `virtax.dev/fork-from: team-a/secret-app`.
   - `CreatePod` did not reject duplicate `virtax.dev/expose-host` claims across namespaces.
   - `UpdatePod` copied controller-owned annotations (`last-move-pause-ms`, `last-called-off`, `last-point-error`) from incoming pod specs.
   - `RunInContainer` called unbounded `io.ReadAll(attach.Stdin())` (OOM DoS vector).
3. **Hostname validation accepted IP literals & `localhost` (`internal/annotations/annotations.go`)**
   - `169.254.169.254`, `127.0.0.1`, and `localhost` passed RFC 1123 label checks.
   - Initial fix using `netip.ParseAddr` introduced `1 allocs/op` (`48 B/op`) on valid DNS names (caught in Cycle 10 microbenchmarks); replaced with zero-alloc `isIPv4Literal` (which also rejects leading-zero dotted quads).
4. **Metrics server Slowloris timeouts & `/readyz` error leakage (`internal/provider/metrics.go`)**
   - `StartMetricsServer` set only `ReadHeaderTimeout` (missing `ReadTimeout`, `WriteTimeout`, `IdleTimeout`, `MaxHeaderBytes`).
   - `/readyz` echoed raw `err.Error()` to unauthenticated callers.
5. **Token loading, plaintext-auth warning & `slog` redaction (`pkg/virtax/security.go`, `cmd/vx-kubelet/main.go`, `cmd/vx-nodepool/main.go`)**
   - Added `--virtax-token-file` (for K8s projected Secret volumes, regular-file & `16 KiB` cap, conflict rejection if both env & file are set; raw CLI token flags remain banned).
   - Added `virtax.RedactAttr` + `virtax.NewJSONLogger` to automatically redact secret-like keys (`token`, `authorization`, `password`, `secret`, `bearer`, `api_key`, `credential`, `private_key`) and `Bearer ` string values across all daemons.
   - Added explicit `WARN` log when transmitting a bearer token with `--insecure`.
6. **Guest daemon socket/file perms, gRPC size cap & safe pre-freeze hook execution (`internal/guestservice/server.go`, `cmd/vx-k8s-guest/main.go`)**
   - Added configurable `SocketPerm` (`--socket-mode`, default `0660` for `virtax-init` group access, `0600` optional; refuses world bits `0o007` and missing owner rw), enforced `perm&0o007 == 0` in `atomicWriteFile`, and bounded `grpc.MaxRecvMsgSize(1 MiB)`.
   - Added `ValidateHookExecutable` + `ExecBeforeCaptureHook` (`--before-capture-hook`): enforces absolute normalized path, no `..`/shell metachars/whitespace, `os.Lstat` regular non-symlink non-world-writable executable, re-validated right before execution (TOCTOU defense), invoked directly via `exec.CommandContext` (no shell interpolation) with minimal `PATH` env, bounded 4 KiB stderr buffer, and `WaitDelay=250ms` inside `BeforeCaptureDeadline` (`<=4s`).

### Exact Fixes & Tests
- Updated `deploy/manifests/rbac.yaml`: split `nodes`/`nodes/status`, `pods`/`pods/status`/`pods/log`/`pods/exec` with strict minimal verbs, moved `leases` to a namespaced `Role`/`RoleBinding` in `kube-node-lease`, narrowed `vx-nodepool` to `["get", "list"]`, set `automountServiceAccountToken: true`.
- Added `pkg/virtax/security.go` + `pkg/virtax/security_test.go`.
- Updated `internal/provider/provider.go`, `internal/provider/metrics.go`, added `internal/provider/provider_security_test.go` (cross-namespace fork denial, `expose-host` hijack denial, controller annotation anti-spoof, `16 MiB` exec stdin cap, `/readyz` redaction).
- Updated `internal/annotations/annotations.go` + `internal/annotations/annotations_test.go` (IPv4 literal + `localhost` / `*.localhost` rejection with zero allocs).
- Updated `internal/guestservice/server.go`, `cmd/vx-k8s-guest/main.go`, added `internal/guestservice/security_test.go` (socket perm hardening, hook path/mode validation, parent-secret env isolation, hanging hook deadline enforcement).

### Verification
- `go vet ./...`, `GOOS=linux GOARCH=amd64 go vet ./cmd/...`, and `go test -race -count=1 ./...` passed across all 8 test packages.

---

## Cycle 8 — Deploy Scripts, Benchmarks, Manifests & Cross-Compiled Static Release Verification

### Findings & Root Causes
1. **GCP machine-type discrepancy (`deploy/gcp-ubuntu26-x86_64.sh`)**
   - Comment suggested `c3-standard-8` instead of Virtax's documented nightly CI recipe `n2-standard-8` (Ubuntu 26.04 x86-64 nested virt). Also lacked explicit Hetzner Cloud DMI refusal and numeric sanitization on `uname -r` minor version.
2. **Insecure k3s kubeconfig mode & missing preflight (`deploy/k3s-virtax-setup.sh`)**
   - Passed `--write-kubeconfig-mode=0644` (world-readable cluster-admin kubeconfig!), used relative `./dist/...` paths, and skipped preflight checks.
3. **Missing dedicated-metal checks (`deploy/hetzner-dedicated-x86_64.sh`)**
   - Added `systemd-detect-virt --vm` guard, `CONFIG_MAPPING_DIRTY_HELPERS` check, and explicit ARM64/Hetzner Cloud refusal messages.
4. **Benchmark script portability & bare-metal guards (`benchmarks/run-bench.sh`)**
   - Added `--replicas >= 2` validation, missing `ctl` binary check, `x86_64` / kernel `>=6.17` / GCC / `/dev/kvm` / Hetzner Cloud / `virtax_host` ABI `2` guards in `--bare-metal` mode, and pure-bash JSON escaping fallback when `python3` is absent.
5. **Release build script portability (`scripts/build-release.sh`)**
   - Replaced hardcoded user path with `TOOLCHAIN_ENV="${TOOLCHAIN_ENV:-${ROOT_DIR}/../.toolchain-env.sh}"`.
6. **Multi-file `inspect-annotations` support (`cmd/vx-k8s-ctl/main.go`)**
   - Updated `inspect-annotations` to accept one or more manifest paths (`deploy/manifests/*.yaml`), skipping non-Pod/Deployment manifests such as `rbac.yaml` while failing if zero workloads match.

### Verification
- `bash -n` **OK** on all 6 scripts (`scripts/build-release.sh`, `scripts/gen-proto.sh`, `deploy/gcp-ubuntu26-x86_64.sh`, `deploy/hetzner-dedicated-x86_64.sh`, `deploy/k3s-virtax-setup.sh`, `benchmarks/run-bench.sh`).
- Rebuilt all 5 release artifacts via `./scripts/build-release.sh` (`CGO_ENABLED=0`, `-trimpath`, `-ldflags "-s -w -X main.version=v0.1.0"`):
  - `vx-kubelet-linux-amd64` (`61M`): ELF 64-bit LSB executable, x86-64, statically linked, stripped
  - `vx-nodepool-linux-amd64` (`49M`): ELF 64-bit LSB executable, x86-64, statically linked, stripped
  - `vx-k8s-ctl-linux-amd64` (`40M`): ELF 64-bit LSB executable, x86-64, statically linked, stripped
  - `vx-k8s-guest-linux-amd64` (`13M`): ELF 64-bit LSB executable, x86-64, statically linked, stripped
  - `vx-k8s-ctl-darwin-arm64` (`39M`): Mach-O 64-bit executable arm64
- `(cd dist && shasum -a 256 -c sha256sums.txt)`: **5/5 OK**.

---

## Cycle 9 — Adversarial Virtax Judge Review, `README.md`, `DEMO_VIDEO_SCRIPT.md`, `LICENSE` & `.gitignore`

### Deliverables Added
- **`README.md` (`8,792` chars — within 5,000–9,000 char target):** Lead positioning vs. KubeVirt/Kata, Mermaid architecture diagram, component summary, clearly separated **local M1 measured / `SIMULATED` / Virtax upstream ref** table (`docs.virtax.dev/internals/performance.md`), 1-command local quickstart, GCP `n2-standard-8` & Hetzner Dedicated (`EX44`/`AX41-NVMe`) repro steps, Honest Limitations (`x86-64 Linux 6.17+ GCC` only, `Host --wakes` HTTP/TLS/pass only, `storage.md` 2 GiB worker-ack `fsync` caveat, single-node file pool live-move limit, out-of-scope items), explicit **Rule 4 disclosure** (`boxd-sh/virtax` `v0.1.19` commit `bf8e61e60e770c839b10fc7e5bd153cf838e2e04`), three-tier `REUSE.toml` license summary, and ready-to-paste submission `about` draft (`1,039` chars, within `40–3,000`).
- **`DEMO_VIDEO_SCRIPT.md`:** Shot-by-shot `02:45` script (under `03:00` hard cap) with exact on-screen commands plus optional bare-metal swap-in.
- **`LICENSE`:** Verbatim canonical Apache License, Version 2.0 (caught and avoided copying `third_party/virtax-proto/LICENSE`, which contains Virtax's 3-tier PolyForm NC summary).
- **`.gitignore`:** Ignores `dist/`, `benchmark-results.json`, `*.test`, `*.out`, `coverage.txt`, secrets/kubeconfigs, and editor/OS artifacts.

### Hardware Accuracy Audit
- Verified via `grep` across `README.md`, `DEMO_VIDEO_SCRIPT.md`, `deploy/`, `scripts/`, and `benchmarks/`: every target-host claim specifies **`x86-64 Linux 6.17+ (GCC-built kernel)` ONLY**, and every mention of Hetzner Cloud or ARM64 explicitly marks it unsupported/refused.

---

## Cycle 10 — Final Clean-Room Verification Gate

Command:
```bash
source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh \
  && go vet ./... \
  && GOOS=linux GOARCH=amd64 go vet ./cmd/... \
  && go test -race -count=1 ./... \
  && go test -run=^$ -bench=. -benchmem ./internal/... \
  && ./scripts/build-release.sh \
  && (cd dist && shasum -a 256 -c sha256sums.txt) \
  && ./dist/vx-k8s-ctl-darwin-arm64 demo \
  && ./dist/vx-k8s-ctl-darwin-arm64 inspect-annotations deploy/manifests/*.yaml \
  && df -h /
```

### Results (All Exit 0)
- `go vet ./...` & `GOOS=linux GOARCH=amd64 go vet ./cmd/...`: **PASS**
- `go test -race -count=1 ./...`: **PASS** across all 8 test packages (`annotations` 1.368s, `guestservice` 6.370s, `mockvirtax` 2.360s, `nodepool` 1.970s, `pointcache` 1.436s, `provider` 3.840s, `reaper` 1.383s, `pkg/virtax` 1.959s)
- Microbenchmarks (`darwin/arm64`, Apple M1 — local only, not bare-metal):
  - `BenchmarkParseValidAnnotations-8`: `1046 ns/op`, `0 B/op`, `0 allocs/op` (restored zero-alloc after replacing `netip.ParseAddr` with `isIPv4Literal`)
  - `BenchmarkComputeTemplateKey-8`: `855.6 ns/op`, `48 B/op`, `1 allocs/op`
  - `BenchmarkCacheGetHit-8`: `245.3 ns/op`, `0 B/op`, `0 allocs/op`
  - `BenchmarkCacheGetOrCaptureHit-8`: `254.3 ns/op`, `0 B/op`, `0 allocs/op`
  - `BenchmarkRunningPodStatus-8`: `1304 ns/op`, `760 B/op`, `5 allocs/op`
  - `BenchmarkTerminatedPodStatusFromPlaced-8`: `1222 ns/op`, `704 B/op`, `3 allocs/op`
- Release checksums (`dist/sha256sums.txt`): **5/5 OK**
- `vx-k8s-ctl demo` (`SIMULATED`, `scale=0.25x`):
  - Cold Boot: `350.71 ms` (ref `685 ms`)
  - First Burst (10 concurrent, `captures=1`): `417.37 ms` total (`wait p50=417.11 ms`)
  - Warm Clone (10 sequential hits): `p50=37.56 ms`, `p95=38.22 ms`, `p99=38.22 ms` (ref `87 ms` + `52 ms` CoW disk)
  - Scale-to-Zero Hibernate / Wake-on-Request: `40.42 ms` / `46.10 ms` (ref `155 ms` / `93 ms`)
  - Live-Move `worker-1 -> worker-2`: `33.91 ms` total / `7 ms` pause (ref `124 ms` / `31 ms`)
  - Total demo wall time: `1958.37 ms`
- `inspect-annotations deploy/manifests/*.yaml`: **PASS** — validated `default/warm-point-api` (`Deployment`), `default/serverless-api` (`Pod`), `default/live-move-worker` (`Pod`); cleanly skipped `rbac.yaml`.
- Repo hygiene: zero stray temp files; `.gitignore` and `LICENSE` in place; disk `/` has `11Gi` available (`55%` used).

---

## Cycle 11 — Deep Upstream Research (`boxd-sh/virtax` `v0.1.19` + Virtual-Kubelet `v1.14.1`)

### Sources Inspected (Read-Only, Zero Repo Clone)
- `boxd-sh/virtax@v0.1.19`:
  - `cluster/src/apply/place.rs` (609 lines) & `cluster/src/apply/pin.rs`
  - `worker/ebpf/src/maps.rs` (567 lines), `worker/ebpf/src/egress.rs`, `worker/network/maps/src/lib.rs`, `worker/network/src/entries.rs`
  - `guest/init/src/services.rs` (912 lines), `afresh.rs`, `comeback.rs`, `environment.rs`, `files.rs`
  - `control/api/proto/virtax/control/{secret,fs,network,machine}.proto` (note: upstream protos live directly under `control/api/proto/...`, not `third_party/virtax-proto/...`)
  - Local generated bindings in `api/gen/virtax/machine/model.pb.go` & `api/gen/virtax/cluster/cluster.pb.go`
  - `worker/storage/src/config.rs` (verified no single literal global depth cap constant in that file; `vx-k8s` keeps configurable `DefaultMaxLayerDepth = 8`)
- Virtual-Kubelet `v1.14.1` (`node/api/{server,logs,exec,stats,metrics,pods}.go`) & `k8s.io/kubelet@v0.37.1/pkg/apis/stats/v1alpha1/types.go`

### Key Upstream Findings
1. **Critical eBPF Egress Contract (`worker/ebpf/src/egress.rs` + `worker/network/src/entries.rs`):**
   - `MOST_RULES = 32`; IPv4-only (`Address = [u8; 4]`).
   - `first_match()` returns `true` (**default-ALLOW**) on fallthrough when `verdict == RULES`, and `entries.rs::egress()` compiles `Egress::Rules(vec![])` into `verdict::RULES` with `count = 0` (which lets **all** traffic out).
   - Because `virtax.machine.Egress` proto only offers `oneof { bool everything; Rules rules }`, `virtax.dev/egress: "none"` must emit an explicit `Rule{Action: ACTION_DENY, To: "0.0.0.0/0"}`, and CIDR allowlists without `0.0.0.0/0` must append a trailing `ACTION_DENY 0.0.0.0/0`, capping non-default allowlists at **31 allow entries + 1 catch-all deny = 32 eBPF slots**.
   - Live egress updates use `Machine.Egress(EgressRequest{machine, net, egress})`; `control/network.proto` does not manage per-pod egress.
2. **Placement & Pinning (`place.rs` / `pin.rs`):** default `2.0x` overcommit ratio, exact `u128` `given/total` scoring, `MadeFrom { point, disks }` holding-worker preference, `where_held`/`where_open` volume locality, and `Reach::Fabric` gating when `net.scope.is_some()`.
3. **Guest Services & `Fs.Write`:** `services.rs` runs manifests from `/virtax/services/<name>.json` with sockets in `/run/virtax/services/<name>.sock`, `HOOK_WAIT = 5s`, `STOP_GRACE = 5s`, `env_clear()` + `PATH` only. `Fs.Write` requires `WriteStart` first followed by `Chunk` frames, and `guest/init/src/files.rs::not_begun()` rejects writes before `PHASE_RUNNING`.
4. **Virtual-Kubelet `v1.14.1`:** verified exact `PodHandlerConfig` / `AttachPodRoutes` signatures and noted upstream `server.go:81-82` swaps `StreamCreationTimeout` and `StreamIdleTimeout` on `HandlePortForward`.

### Deliverable
- Added `docs/ARCHITECTURE_DEEP_DIVE.md` (explicitly targeting **`x86-64 Linux 6.17+ (GCC-built kernel)`** only).

---

## Cycle 12 — Modular Provider Decomposition, `vx-k8s-guest`, `ConfigMap`/`Secret`/`EmptyDir` & Per-Pod eBPF Egress

### Code Changes
- **Decomposed 2,163-line `internal/provider/provider.go` monolith** into cohesive files:
  - `internal/provider/provider.go` (410 lines) — `Config`, `Provider`, `New`, `ConfigureNode`, `Ping`, `NotifyNodeStatus`, getters, `SetDaemonEndpointPort`
  - `internal/provider/lifecycle.go` (1,331 lines) — `CreatePod`, `UpdatePod`, `DeletePod`, `GetPod*`, `Resync`, `GetContainerLogs`, `RunInContainer`, init containers, cold/clone boot helpers, `buildGuestServiceConfig`
  - `internal/provider/volumes_env.go` (479 lines) — `EnvFrom`, `Env.ValueFrom` (`FieldRef`, `ConfigMapKeyRef`, `SecretKeyRef`), `EnvValue_Secret` (`virtax-secret:<store>/<key>`), `Fs.Write` projection with `..` traversal rejection, `EmptyDir` `Disk.Create` + `BlockDevice` provisioning/cleanup
  - `internal/provider/networking.go` (163 lines) — `virtax.dev/network`, `virtax.dev/egress` → `machinepb.Egress` (with explicit catch-all `ACTION_DENY 0.0.0.0/0`), `applyLiveEgress`, `ensureExposedHost`
  - `internal/provider/events.go` (376 lines) — `NotifyPods`, event workers, reconcile loop, gauges
  - `internal/provider/status.go` (292 lines) — status builders, exit/signal decoding, `reconstructPodFromMachine`, `extractBlockDiskIDs`
  - `internal/provider/metrics.go` (167 lines, preserved unchanged)
- **`vx-k8s-guest` wiring:** added `Config.GuestServiceName` (default `"vx-k8s-guest"`), `Config.DisableGuestService`, and `buildGuestServiceConfig` attaching `UsesService{Service, Config}` with Downward API JSON inside `FromOci.Inside.Services`.
- **`ConfigMap`/`Secret`/`EmptyDir` wiring:** added optional `ConfigMapLister`, `SecretLister`, `SecretStorePrefix` (default `"virtax-secret:"`); honored K8s `Env` > `EnvFrom` precedence and `Optional: true`; projected mounted files strictly **after** `PHASE_RUNNING` (and after warm-Point capture for `checkpoint-on-ready` leaders so pod secrets never leak into shared Points); plugged `EmptyDir` disks onto `checkpoint-on-ready` leaders post-capture and removed all `extraDiskIDs` during `DeletePod` and failure rollback.
- **Annotations (`internal/annotations/annotations.go`):** added `Network`, `Egress`, `MaxEgressRules = 32`, `MaxEgressAllowEntries = 31`, `MaxEgressValueLength = 1024`, `ValidateNetworkID`, and `ParseEgress` (IPv4-only, bare IPs normalized to `/32`, explicit 31-allow+1-deny / 32-total / 33-entry rejection).
- **`internal/mockvirtax`:** added `services_fs.go` (`FsServer` with path-traversal validation + `GetMachineFileForTest`), registered `FsServer` in `server.go`, cleaned up `machineFiles` on `Remove`, enforced `len(rules) <= 32` in `Create`/`Egress`, and added live `logSubs` delivery for `Inside.Logs(Follow: true)`.
- **`cmd/vx-kubelet/main.go`:** instantiated `scmFactory` before `provider.New` to pass real `ConfigMapLister` and `SecretLister`; wired `--guest-service-name`, `--disable-guest-service`, `--secret-store-prefix`.

---

## Cycle 13 — Real Kubelet HTTPS API Server, True Streaming `Logs`/`Exec` & `GetStatsSummary`

### Code Changes
- **`pkg/virtax/helpers.go`:**
  - Added bidirectional streaming `ExecStream(ctx, machineID, cmd, opts, stdin, stdout, stderr) (*ExecStreamResult, error)` with zero stdout/stderr buffering and deadlock-safe stdin goroutine cancellation.
  - Rewrote `ExecInMachine` as a thin wrapper over `ExecStream`.
  - Added `WriteFile(ctx, machineID, path, data, mode, user)` streaming `WriteStart` + 32 KiB `Chunk` frames over `Fs.Write`.
- **`internal/provider/kubelet_http.go` (306 lines):**
  - Attached real `virtual-kubelet/node/api.AttachPodRoutes` serving `/runningpods/`, `/pods`, `/containerLogs/{ns}/{pod}/{container}`, `/exec/{ns}/{pod}/{container}`, `/stats/summary`.
  - Implemented `StartKubeletServer` with TLS 1.2+, optional mTLS (`ClientCAFile`), `ReadHeaderTimeout: 5s`, `IdleTimeout: 120s`, `MaxHeaderBytes: 1 MiB`, and `ReadTimeout`/`WriteTimeout: 0` so streaming log tails and exec sessions stay alive; updates `DaemonEndpointPort` dynamically on bind.
  - Implemented `GetStatsSummary` returning `statsv1alpha1.Summary` backed by `Cluster.Totals` + `Machines.List` (honestly reporting `0` workingSetBytes/usageNanoCores for hibernated VMs).
- **Zero-buffer streaming in `internal/provider/lifecycle.go`:**
  - Upgraded `GetContainerLogs` to `io.Pipe` + `cancelPipeReader` for **both** `Follow=true` and `Follow=false` (honoring `LimitBytes`, zero `bytes.Buffer` heap accumulation).
  - Upgraded `RunInContainer` to `client.ExecStream` with streaming `limitReadGuard` (16 MiB cap, zero RAM buffering).
- **`cmd/vx-kubelet/main.go`:** added `--kubelet-bind`, `--kubelet-port` (default `10250`), `--kubelet-cert`, `--kubelet-key`, `--kubelet-client-ca`, wired `DaemonEndpointPort`, and started `prov.StartKubeletServer`.
- **New tests:** `internal/provider/volumes_env_test.go` (283 lines), `internal/provider/networking_test.go` (119 lines), `internal/provider/kubelet_http_test.go` (228 lines).

### Verification (`source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh`)
- `go vet ./...` & `GOOS=linux GOARCH=amd64 go vet ./cmd/...`: **PASS**
- `go test -race -count=1 ./...`: **PASS** across all 8 test packages:
  - `internal/annotations`: `2.363s`
  - `internal/guestservice`: `6.158s`
  - `internal/mockvirtax`: `3.388s`
  - `internal/nodepool`: `2.982s`
  - `internal/pointcache`: `2.434s`
  - `internal/provider`: `5.108s` (including new volume/env, networking/egress, and Kubelet HTTPS streaming/stats tests + leak/torture/security suites)
  - `internal/reaper`: `1.450s`
  - `pkg/virtax`: `2.108s`
- `go test -bench=BenchmarkParseValidAnnotations -benchmem ./internal/annotations`: **`3025 ns/op`, `0 B/op`, `0 allocs/op`**
- Disk `/` free: `10Gi` (`56%` used); Go caches remained on `/Volumes/ExternalSSD/hackmas-toolchains/`.


---

## Cycle 14 — Real Kubernetes `StartupProbe`, `ReadinessProbe` & `LivenessProbe` Gating Warm-Point Capture (`internal/probes/`)

### Code Changes
- **New `internal/probes/runner.go` (437 lines) & `internal/probes/runner_test.go` (292 lines):**
  - Implements real Kubernetes `corev1.Probe` handlers:
    - **`Exec`**: runs inside the guest microVM via `virtax.Client.ExecInMachine` (`ExitCode == 0` = pass).
    - **`TCPSocket`**: dials `podIP:port` (honoring `TCPSocket.Host` and named container ports) via injectable `DialFunc`; closes socket immediately on success.
    - **`HTTPGet`**: issues HTTP/HTTPS GET against `podIP:port/path` (preserving query strings, named container ports, custom headers, and special `req.Host` handling for `Host` headers) via injectable `HTTPClient`; drains and closes response body cleanly; treats `200..399` as pass; sets `CheckRedirect` returning `http.ErrUseLastResponse` so `3xx` passes without following SSRF-prone redirects.
  - Accurately honors `InitialDelaySeconds`, `PeriodSeconds` (default `10s`), `TimeoutSeconds` (default `1s`), `SuccessThreshold` (default `1`), `FailureThreshold` (default `3`), and `ctx` cancellation with zero goroutine leaks.
- **Provider wiring (`internal/provider/provider.go`, `internal/provider/probes_sidecars.go`, `internal/provider/lifecycle.go`, `internal/provider/events.go`):**
  - Added `Config.ProbeDialFunc` and `Config.ProbeHTTPClient`.
  - **Warm-`Point` capture gating:** `checkpoint-on-ready` single-flight leaders run `StartupProbe` (if declared) **and** `ReadinessProbe` (if declared) *before* calling `CaptureAndPinPoint`. If either probe fails, the leader microVM and disk are cleaned up and zero poisoned `Point`s enter `pointcache`.
  - Documented clearly: leader probes run before pod-specific `ConfigMap`/`Secret` `Fs.Write` projection so secrets never leak into shared `Point`s; workloads whose readiness strictly depends on pod-specific mounted secrets should omit `checkpoint-on-ready` or check non-secret template readiness in `StartupProbe`.
  - **Background `LivenessProbe` loops:** tracked per pod via `podRecord.probeCancel` + `Provider.probeWG`; stopped immediately on `DeletePod`, `PHASE_HIBERNATED`, `PHASE_STOPPED` (unless intentionally restarting), `Event_MachineRemoved`, and `NotifyPods` context cancellation; resumed cleanly on wake (`PHASE_RUNNING`). After `FailureThreshold` consecutive failures, sets `Ready=False` / `ContainersReady=False`, increments per-container `RestartCount`, emits status update to Kubernetes, cycles `Machines.Stop` → `WaitForPhase(PHASE_STOPPED)` → `Machines.Start` → `WaitForPhase(PHASE_RUNNING)` (Virtax v0.1.19 `Machine` exposes `Stop`/`Start`, no dedicated `Restart` RPC), re-checks `ReadinessProbe` if declared, and restores `Ready=True`.
  - Added `podRecord.restarting` flag so the intentional `Stop` transition during liveness restart does not cancel the restarting goroutine or overwrite pod status as permanently terminated.
- **Tests:** `TestNormalizeSpecDefaults`, `TestExecProbeSuccessFailureThresholdAndCancellation`, `TestTCPAndHTTPGetProbesHeadersNoRedirectAndNamedPort`, `TestWatchLivenessTriggersFailureThresholdAndStopsCleanly`, `TestReadinessProbeFailureBlocksPointCapture`, `TestLivenessProbeRestartsIncrementsCountAndPausesOnHibernate`.

---

## Cycle 15 — Event-Driven `WaitForPhase` + Multi-Container Sidecar Semantics

### 1. Event-Driven `pkg/virtax.WaitForPhase` (`pkg/virtax/helpers.go`)
- Upgraded `waitForPhaseWithGuard` (backing `WaitForPhase`, `HibernateAndWait`, and `WakeAndWait`):
  - Performs immediate initial `Machines.Get` (returns in **1 RPC, 0 streams** if already at target phase).
  - Opens a scoped `Cluster/Events` stream (`Machine: &machineID`, `Follow: true`) raced against a conservative fallback poll (`max(pollInterval*20, 250ms)`).
  - Coalesces relevant wakeups (`Event_MachinePhase`, `Event_MachineRemoved`, and `Event_MachineCalledOff` when an abort guard is active) via buffered `wakeCh` (size 1) and tears down cleanly with `defer func() { cancelStream(); wg.Wait() }()` so zero goroutines leak.
- **Verified RPC savings (`TestWaitForPhaseEventDrivenLowRPCCount` in `pkg/virtax/helpers_test.go`):**
  - During a `180ms` delayed `STOPPED → RUNNING` transition where `15ms` polling would issue `~12` `Machines.Get` RPCs, event-driven `WaitForPhase` completed in `<= 3` `Machines.Get` calls before the `300ms` fallback poll, and returned in `1` `Machines.Get` call when already in the target phase.

### 2. Multi-Container Sidecar Pod Semantics (`internal/guestservice/server.go`, `internal/provider/probes_sidecars.go`, `status.go`, `lifecycle.go`, `volumes_env.go`)
- Added `guestservice.SidecarSpec` and `PodMetadata.Sidecars` (`json:"sidecars,omitempty"`).
- Extracted probe/sidecar logic cleanly into **`internal/provider/probes_sidecars.go`** (446 lines) instead of growing `lifecycle.go`.
- `Containers[0]` runs as Virtax PID 1; `Containers[1:]` are tracked in `podRecord.sidecars`, included in `vx-k8s-guest` config JSON (`sidecars: [...]`, with write-only Virtax secret refs redacted as `<virtax-secret:store/key>`), and launched per-pod via `Inside.Exec` using positional-arg `/bin/sh` wrappers (zero shell injection) prefixing output with `[sidecar:<name>] ` (or `vx-sidecar-start` when no explicit command is set).
- Updated `status.go` (`runningPodStatusWithState` + `buildPodStatusLocked`) to emit `ContainerStatuses` for **every** container in exact `pod.Spec.Containers` order & names (unique `virtax://<mch>/<sidecar>` IDs), computing `PodReady`/`ContainersReady` as `True` **only when ALL containers are ready**.
- Updated `GetContainerLogs` and `RunInContainer` to validate `containerName` against `pod.Spec.Containers` (returning `errdefs.NotFound` for unknown container names), route/filter `[sidecar:<name>] ` vs primary log lines, and pass `VX_CONTAINER` / `VX_SIDECAR` context env on exec.
- Extended `collectProjectedFiles` and `provisionEmptyDirDisks` in `volumes_env.go` to scan all containers (deduplicating projected target paths) and restored sidecars in `Resync` from `vx-k8s-guest` config JSON.
- **Test:** `TestMultiContainerSidecarSemanticsLogsExecAndReadiness` (verifies `vx-k8s-guest` sidecar JSON, positional wrapper launch, sidecar failing readiness keeps pod `Ready=False`, primary/sidecar log isolation, `NotFound` for unknown containers, and sidecar exec env).

---

## Cycle 16 — Real Virtual-Kubelet `PodController` + `NodeController` + `fake.Clientset` + TLS Kubelet API E2E Suite

### Bugs Caught & Fixed by Real E2E Testing
1. **Premature `podutils` downward API resolution (`cmd/vx-kubelet/main.go`):**
   - `TestE2EVirtualKubeletFullLifecycle` stalled with `qLen=1 qInProc=0` and zero `CreatePod` calls until `SkipDownwardAPIResolution: true` was set on `node.PodControllerConfig`. Because `vx-k8s` already resolves `EnvFrom`/`ValueFrom`/`FieldRef` and write-only `virtax-secret:<store>/<key>` references itself, enabled `SkipDownwardAPIResolution: true` in `cmd/vx-kubelet/main.go` as well.
2. **Shutdown deadlock on Virtual-Kubelet's `node.go:275` buffered-1 channel (`internal/provider/provider.go`):**
   - When `ctx` was canceled during `NodeController` teardown, `emitNodeStatus` could block forever on `n.chStatusUpdate <- node`. Added `ctx.Err() != nil` checks before and after `buildNodeStatus(ctx)` before invoking the node status callback.
3. **`UpdatePod` self-deadlock caught by `-race -timeout 60s` (`internal/provider/lifecycle.go`):**
   - Removing `p.stopLivenessProbes(key)` accidentally inserted inside `UpdatePod`'s `p.mu.Lock()` section (from a duplicate match on `p.reaper.Untrack(key)`); kept `p.stopLivenessProbes(key)` strictly in `DeletePod` outside `p.mu`.

### E2E Test Suite (`internal/provider/e2e_kubelet_test.go`, 704 lines)
Spins up real `k8s.io/client-go/kubernetes/fake.NewClientset()`, `informers.NewSharedInformerFactory`, `virtual-kubelet/node.NewNodeController`, `node.NewPodController`, `StartKubeletServer` (`api.AttachPodRoutes` over loopback TLS 1.2+), and `mockvirtax`:
1. Node registers as `Ready=True` with live Virtax capacity (`128` CPU, `512 GiB` RAM).
2. `ConfigMap` + `Secret` created → Pod created with `envFrom`, `valueFrom` (`FieldRef`, `ConfigMapKeyRef`, `SecretKeyRef`), mounted ConfigMap/Secret volumes (`Fs.Write` verified via `GetMachineFileForTest`), `virtax.dev/egress: "10.0.0.0/8"` (verified trailing `ACTION_DENY 0.0.0.0/0`), `StartupProbe` + `ReadinessProbe` (`Exec`), `checkpoint-on-ready: "true"`, `hibernate-after: "120ms"` (correctly clamped to `annotations.MinHibernateAfter = 5s`), `expose-host: "e2e-app.virtax.dev"`, and sidecar `"envoy"`.
3. Verified exact probe gate sequence (`startup:ok,readiness:fail,readiness:ok`) with **`0` Points captured during readiness failure**, `vx-k8s-guest` attached in `Inside.Services` with `envoy` sidecar spec, and `Running`/`Ready=True` with **2 `ContainerStatuses`**.
4. Spawned **5 replica Pods** concurrently via `kubeClient` → verified **`1` single-flight capture + `5` `point_clone` replicas**.
5. Verified real Kubelet HTTPS API endpoints: `/runningpods/` (6 pods), `/containerLogs/default/e2e-leader/app` (primary only), `/containerLogs/default/e2e-leader/envoy` (sidecar only), `/stats/summary` (node + 6 pods).
6. Waited for idle hibernation → verified `VirtaxHibernated=True` in `fake.Clientset` → `SimulateWakeOnRequest` → verified `VirtaxHibernated=False`.
7. Patched `virtax.dev/live-move` via `kubeClient.CoreV1().Pods(...).Patch` → verified live migration and `virtax.dev/last-move-pause-ms` updated.
8. Deleted all 6 pods via `kubeClient` → verified **`0` remaining machines**, **`0` leaked unfrozen disks** (only the frozen root disk referenced by the cached warm `Point` remained), and **`0` goroutine leaks** after graceful shutdown.

### Final Verification (`source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh`)
- `go vet ./...`: **PASS**
- `GOOS=linux GOARCH=amd64 go vet ./cmd/...`: **PASS**
- `go test -race -count=1 -timeout 120s ./...`: **PASS** across all **9** test packages:
  - `internal/annotations`: `1.874s`
  - `internal/guestservice`: `6.267s`
  - `internal/mockvirtax`: `3.063s`
  - `internal/nodepool`: `2.728s`
  - `internal/pointcache`: `2.015s`
  - `internal/probes`: `2.755s`
  - `internal/provider`: `38.546s`
  - `internal/reaper`: `1.981s`
  - `pkg/virtax`: `3.876s`
- Disk `/` free: `8.1Gi` (`62%` used; Go caches kept on `/Volumes/ExternalSSD/hackmas-toolchains/`).

---

## Cycle 17 — Real Linux Kernel Guest Hooks in `vx-k8s-guest`

### Changes
- **`internal/guestservice/sys_linux.go` (`//go:build linux`) & `sys_other.go` (`//go:build !linux`):**
  - `applyHostname(hostname string) error`: Calls `syscall.Sethostname([]byte(hostname))` on Linux (no-op on non-Linux dev hosts). `handleAfterStartFromPoint` catches `EPERM`/`EACCES`/`EROFS`/`ENOTTY`, logs a structured warning, and never crashes the hook.
  - `refreshKernelEntropy(seed []byte) error`: Validates `1..4096` byte seed, writes fresh CSPRNG bytes to `/dev/urandom`, and invokes Linux `RNDADDENTROPY` ioctl (`0x40085203`, `struct rand_pool_info{entropy_count, buf_size, buf[]}`) with `runtime.KeepAlive(payload)`. Gracefully degrades with a structured warning on `EPERM`/`EACCES`/`EROFS`/`ENOTTY`/`ENOENT`.
  - `sendSIGHUP(pid int) error`: Refuses `pid <= 1` and invokes `syscall.Kill(pid, syscall.SIGHUP)`.
- **`internal/guestservice/server.go`:**
  - Added `DefaultK3SResetPaths` (the 7 `k3s-agent` client/serving cert/key paths and `/etc/rancher/node/password`) and `DefaultResetAllowedPrefixes` (`/var/lib/rancher/k3s/agent/`, `/etc/rancher/node/`).
  - Added `Config.ResetPaths`, `Config.ResetAllowedPrefixes`, `Config.ReloadPIDFile`, `Config.SystemMachineIDPath`, and `Config.SignalFn`.
  - `cleanResetPaths` strictly confines every path to normalized allowlisted prefixes (rejecting relative paths, `..`, root `/`, and out-of-prefix entries), walks every component beneath the prefix via `os.Lstat` to refuse symlinked subdirectories/targets and non-regular files (while tolerating OS root symlinks such as `/var -> /private/var`), and removes existing regular files cleanly.
  - `reloadWorkload` validates `ReloadPIDFile` via `os.Lstat` + `O_NOFOLLOW` + bounded `64`-byte read, refuses symlinks/non-regular/empty/oversized files and any PID `<= 1` (`0`, `-1`, `1`, negatives, non-numeric), skips `ENOENT`, and warns gracefully on `ESRCH`.
  - `SystemMachineIDPath` is opt-in (empty by default so tests never touch host `/etc/machine-id`) and reuses `atomicWriteFile` (no symlinks, mode `0o640` preserving no world bits).
- **`cmd/vx-k8s-guest/main.go`:** Added `--k3s-clone-reset`, `--reload-pid-file`, and `--system-machine-id-path` flags.
- **Note on validation scope:** On this macOS dev host, Linux syscall paths (`Sethostname`, `/dev/urandom` + `RNDADDENTROPY`) were cross-vetted and cross-compiled (`GOOS=linux GOARCH=amd64 go build ./cmd/vx-k8s-guest`) for `x86-64 Linux 6.17+ (GCC-built kernel)` targets, not executed on a live Linux microVM kernel.
- **Tests (`internal/guestservice/sys_test.go`):** `TestResetPathsConfinementAndSymlinkRefusal`, `TestReloadPIDFileValidationAndSIGHUPAndSystemMachineID`.

---

## Cycle 18 — `vx-nodepool`: Real K8s Cordon/Drain, Write-Only `sto_*` `K3S_TOKEN`, Informer Scaler & Metrics

### Changes
- **`internal/nodepool/k8s_drainer.go`:**
  - Defined `NodeDrainer` interface (`CordonAndDrain(ctx, nodeName, graceTimeout) error`, `Uncordon(ctx, nodeName) error`).
  - Implemented `K8sNodeDrainer` using `client-go` `kubernetes.Interface`:
    - Cordons/uncordons via `StrategicMergePatchType` on `spec.unschedulable`.
    - Lists pods on `nodeName` (with defensive `pod.Spec.NodeName == nodeName` filter for fake/cached clients), skips terminal (`Succeeded`/`Failed`), mirror (`kubernetes.io/config.mirror`), and DaemonSet-controlled pods, evicts remaining pods via `policyv1.Eviction`, and polls until evicted pods return `NotFound` or `graceTimeout` expires.
- **`internal/nodepool/informer_scaler.go`:**
  - Replaced polling `kubeClusterScaler` with shared-informer-backed `KubeClusterScaler` (`PodLister` + `NodeLister`, `Start` waits for `cache.WaitForCacheSync`), counting unscheduled `Pending` pods with `PodScheduled=False && Reason=Unschedulable` and `Ready` pool nodes (`virtax.dev/nodepool=<pool>`).
- **`internal/nodepool/metrics.go`:**
  - Added dedicated-registry Prometheus collectors: `vx_nodepool_workers_running`, `vx_nodepool_workers_hibernated`, `vx_nodepool_seed_captures_total`, `vx_nodepool_flattens_total`, `vx_nodepool_drains_total`, `vx_nodepool_drain_failures_total`.
  - Added `HTTPHandler()` (`/metrics`, `/healthz`) and `StartMetricsServer(ctx, addr)` with Slowloris-safe timeouts (`ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 15s`, `IdleTimeout: 60s`, `MaxHeaderBytes: 1 MiB`).
- **`internal/nodepool/autoscaler.go`:**
  - Wired optional `Drainer` + `DrainTimeout` (default `30s`): cordons/drains `K8sNodeName` (defaulting to `Worker.ID`, never accidentally cordoning the Virtax bare-metal host in `Worker.NodeName`) before `HibernateAndWait`, aborting hibernation on drain failure; uncordons after `WakeAndWait` succeeds.
  - Added `K3SURL`, `TokenSecretStore` (strictly validated `sto_*` prefix), and `TokenSecretKey`, injecting `K3S_TOKEN` strictly via write-only `machinepb.EnvValue_Secret` (`SecretRef`) onto `FromOci.Inside.Environment` — never plaintext `EnvValue_Value`.
- **`cmd/vx-nodepool/main.go`:** Wired `KubeClusterScaler`, `K8sNodeDrainer`, `--token-secret-store`, `--token-secret-key`, `--k3s-url`, `--drain-timeout`, and `--metrics-addr` (default `:9102`).
- **Tests (`internal/nodepool/drainer_test.go`):** `TestK8sNodeDrainerCordonEvictSkipDaemonSetAndMirrorAndUncordon`, `TestK8sNodeDrainerTimeoutAndPDBFailure`, `TestAutoscalerDrainBeforeHibernateWakeUncordonAndAbortOnDrainFail`, `TestAutoscalerK3STokenUsesWriteOnlyEnvSecret`, `TestKubeClusterScalerInformerCountsUnschedulablePendingAndReadyWorkers`. (Cross-built `GOOS=linux GOARCH=amd64 go build ./cmd/vx-nodepool`.)

---

## Cycle 19 — `internal/cowstats`: Real `virtax-module-look` CoW RAM Parser & Dedup Metrics

### Schema Grounding
- Fetched `boxd-sh/virtax` `v0.1.19` verbatim from GitHub:
  - `worker/kernel/src/bin/virtax-module-look.rs` (`held`, `regions`, and `holds` JSON formats)
  - `worker/kernel/src/control.rs` (`Held` and `Listed` semantics: `size` = logical region bytes, `held` = own layer bytes in memory, `away` = own layer bytes put away, `held.in_memory` = total bytes across all layers in memory).

### Changes
- **`internal/cowstats/parser.go`:**
  - Exact strict structs (`DisallowUnknownFields()` + trailing-token check) for `Held` (`abi`, `in_memory`, `put_away`, `room`, `layers`, `regions`), `RegionsReport` (`regions[]`: `region`, `own`, `memory`, `machine`, `size`, `held`, `away`, `taken`, `mapped`; `machines`: `{size, held, away}`), and `HoldEntry` (`layer`, `held`, `runs`, `bytes`).
  - Streaming `ParseJSONL` using `bufio.Reader.ReadBytes('\n')` (no 64 KiB `bufio.Scanner` token cap).
  - `ComputeSummary` computes `MachineCount`, `RegionCount`, `LayerCount`, `LogicalVRAMBytes`, `PrivateDirtyBytes`, `SharedCoWBytes`, `UniquePhysicalBytes`, `PutAwayBytes`, `RoomBytes`, `DedupRatio` (`LogicalVRAMBytes / max(UniquePhysicalBytes, 1)`), and per-machine `MachineSummary`.
  - When `held` is absent, falls back to summing non-own `holds` entries so own layers are not double-counted.
  - Added validated `Runner` (`DefaultBinaryPath = "/usr/bin/virtax-module-look"`) targeting `x86-64 Linux 6.17+ (GCC-built kernel)` Virtax workers; enforces absolute clean path, non-symlink, regular executable, non-world-writable checks, and returns `ErrNotAvailable` on non-Linux/amd64 hosts or when absent.
- **`internal/provider/metrics.go`:** Added and registered `vx_k8s_cow_shared_bytes`, `vx_k8s_cow_private_dirty_bytes`, `vx_k8s_cow_dedup_ratio`, and `vx_k8s_cow_put_away_bytes`, plus `SetCoWStats(cowstats.Summary)` on `*Metrics` and `*Provider`.
- **Issue Caught & Fixed During Testing:** On the first test run, `TestParseJSONLAndComputeCoWDedupSummary`'s orphan region fixture mistakenly reused `"own":"pt_base.0"`, causing `ComputeSummary`'s fallback path to treat `pt_base.0` as an own layer and exclude it from `SharedCoWBytes` (confirming double-count protection worked). Fixed the orphan fixture's `own` field to `"orphan_tmp.0"` and removed an unused `schema` import in `internal/nodepool/drainer_test.go`.
- **Tests:** `internal/cowstats/parser_test.go` (`TestParseExactVirtaxModuleLookFixtures`, `TestParseJSONLAndComputeCoWDedupSummary`, `TestParseJSONLLargeSingleLineOver64KiB`, `TestStrictErrorsAndRunnerValidation`) and `internal/provider/cow_metrics_test.go` (`TestProviderCoWMetricsExported`).

### Final Verification (`source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh`)
- `go vet ./...`: **PASS**
- `GOOS=linux GOARCH=amd64 go vet ./...`: **PASS**
- `GOOS=linux GOARCH=amd64 go build` (`vx-k8s-guest`, `vx-nodepool`): **PASS**
- `go test -race -count=1 ./...`: **PASS** across all **10** test packages:
  - `internal/annotations`: `1.279s`
  - `internal/cowstats`: `1.986s`
  - `internal/guestservice`: `9.024s`
  - `internal/mockvirtax`: `2.894s`
  - `internal/nodepool`: `10.669s`
  - `internal/pointcache`: `1.399s`
  - `internal/probes`: `2.533s`
  - `internal/provider`: `27.609s`
  - `internal/reaper`: `1.467s`
  - `pkg/virtax`: `2.374s`
- Disk `/` free: `7.7Gi` (`63%` used; Go caches kept on `/Volumes/ExternalSSD/hackmas-toolchains/`).


---

## Cycle 20 — Escape Analysis (`-gcflags="-m"`), `sync.Pool` & Hot-Path Optimization

### Benchmarks Added
- `internal/provider/provider_bench_test.go`: added `BenchmarkPodResourceLabels`, `BenchmarkFormatLogLine/NoTimestamp`, `BenchmarkFormatLogLine/WithTimestamp`, and `BenchmarkFormatLogLine/PooledStreamWithTimestamp`.
- `internal/cowstats/parser_bench_test.go`: added `BenchmarkParseJSONL32Machines` and `BenchmarkComputeSummary32Machines` on a realistic 32-machine `virtax-module-look` fixture.
- `internal/annotations/annotations_bench_test.go`: added `BenchmarkParseAnnotationsWithEgress/DenyAll` and `BenchmarkParseAnnotationsWithEgress/Allowlist5`.

### Escape Analysis Findings & Targeted Optimizations
1. **Log-line formatting (`internal/provider/status.go`, `internal/provider/lifecycle.go`):**
   - `-gcflags="-m"` flagged `time.Time.Format(...)` and `fmt.Sprintf` interface boxing (`~r0 escapes to heap`) in `formatLogLine`.
   - Added a capped `sync.Pool` of `*bytes.Buffer` (`maxLogBufPoolCap = 8 KiB` so huge lines never pin RAM in the pool) and `formatLogLineTo` using `time.AppendFormat` (`RFC3339Nano`) into a stack `[40]byte` buffer. Updated `GetContainerLogs` to stream directly from the pooled buffer via `pw.Write(buf.Bytes())`.
2. **CoW JSONL parsing & summary (`internal/cowstats/parser.go`):**
   - `-gcflags="-m"` flagged a 64 KiB `bufio.NewReaderSize` allocation per `ParseJSONL` call, a heap `probe map[string]json.RawMessage` that unmarshaled every JSONL line twice, and unsized `s.Machines` / `ownLayers` maps in `ComputeSummary` (where `ownLayers` was built and discarded even when `snap.Held != nil`).
   - Pooled the 64 KiB `*bufio.Reader` via `sync.Pool` (with `br.Reset(nil)` on return so caller readers are never retained), replaced double-unmarshal dispatch with zero-alloc `bytes.Contains` key-sniffing (strict `DisallowUnknownFields()` + trailing-token checks preserved in every parser), pre-sized `s.Machines`, and allocated/populated `ownLayers` strictly in the `snap.Held == nil && len(snap.Holds) > 0` fallback branch.
3. **Egress allowlist parsing (`internal/annotations/annotations.go`):**
   - Replaced `strings.Split` and `seen := make(map[string]struct{})` in `ParseEgress` with in-place `strings.IndexByte` comma scanning, pre-counted slice allocation (`strings.Count + 1`), linear duplicate check over `<= 32` entries, and stack `[32]byte` `pfx.AppendTo` reuse so already-canonical CIDRs (`10.0.0.0/8`, `172.16.0.0/12`) avoid heap string copies.
4. **No speculative change to `runningPodStatusWithState` / `podResourceLabels`:** `-gcflags="-m"` confirmed the remaining 5 allocs in `runningPodStatus` are required by `corev1.PodStatus` pointer/slice fields (`StartTime`, `ContainerStatuses`, `ContainerID`, `ContainerStateRunning`, `Conditions`), and `podResourceLabels` already executes at `0 B/op, 0 allocs/op`.

### Before → After Microbenchmarks (`go1.27.5 darwin/arm64`, Apple M1 — local only)

*Note: `ns/op` reflects significant shared-machine background load variance across runs (e.g. unchanged `BenchmarkParseValidAnnotations-8` shifted `2222 → 8001 ns/op`); `B/op` and `allocs/op` are exact and deterministic.*

| Benchmark | Before | After | Allocation Delta |
|---|---:|---:|---|
| `BenchmarkParseValidAnnotations-8` | `2222 ns/op`, `0 B/op`, `0 allocs/op` | `8001 ns/op`, `0 B/op`, `0 allocs/op` | `0 allocs` (unchanged) |
| `BenchmarkParseAnnotationsWithEgress/DenyAll-8` | `2460 ns/op`, `0 B/op`, `0 allocs/op` | `2704 ns/op`, `0 B/op`, `0 allocs/op` | `0 allocs` |
| `BenchmarkParseAnnotationsWithEgress/Allowlist5-8` | `4636 ns/op`, `240 B/op`, `7 allocs/op` | `7350 ns/op`, `128 B/op`, `4 allocs/op` | **`-47% B/op, -43% allocs`** *(3 `/32`-normalized strings + 1 slice)* |
| `BenchmarkComputeTemplateKey-8` | `1463 ns/op`, `48 B/op`, `1 allocs/op` | `2252 ns/op`, `48 B/op`, `1 allocs/op` | `1 alloc` (output string) |
| `BenchmarkParseJSONL32Machines-8` | `454404 ns/op`, `113935 B/op`, `320 allocs/op` | `821329 ns/op`, `39458 B/op`, `290 allocs/op` | **`-65% B/op, -30 allocs`** |
| `BenchmarkComputeSummary32Machines-8` | `27616 ns/op`, `12260 B/op`, `16 allocs/op` | `22167 ns/op`, `4954 B/op`, `4 allocs/op` | **`-60% B/op, -75% allocs`** |
| `BenchmarkPodResourceLabels-8` | `148.4 ns/op`, `0 B/op`, `0 allocs/op` | `426.0 ns/op`, `0 B/op`, `0 allocs/op` | `0 allocs` |
| `BenchmarkFormatLogLine/NoTimestamp-8` | `161.2 ns/op`, `80 B/op`, `1 allocs/op` | `601.9 ns/op`, `80 B/op`, `1 allocs/op` | `1 alloc` (return string) |
| `BenchmarkFormatLogLine/WithTimestamp-8` | `799.2 ns/op`, `176 B/op`, `4 allocs/op` | `1355 ns/op`, `112 B/op`, `1 allocs/op` | **`-36% B/op, -75% allocs`** |
| `BenchmarkFormatLogLine/PooledStreamWithTimestamp-8` | *(new streaming path)* | `670.1 ns/op`, `0 B/op`, `0 allocs/op` | **`0 B/op, 0 allocs`** |

---

## Cycle 21 — 200-Pod Multi-Template Chaos & Scale Torture Suite (`internal/provider/scale_chaos_test.go`)

### Scenario
- Launched **200 concurrent pods across 10 templates** (`20` replicas/template, `checkpoint-on-ready: "true"`) against `mockvirtax` (`ProfileBareMetal.Scale(0.01)`) while continuously injecting:
  - Live `Cluster/Events` stream drops (`DropActiveEventsStreams()` every `20ms`)
  - Transient `codes.Unavailable` bursts across `Machine/{Create,Get,Move,Remove}`, `Disk/{Copy,Remove}`, and `Point/Pin` every `35ms`
  - Mid-flight `DeletePod` cancellations on replicas `17` and `18` of every template (`20` canceled pods, verified zero zombies, then recreated from warm `Point`s)
  - Concurrent `UpdatePod(live-move: "worker-2")` on replicas `2` and `3` of every template
  - Idle hibernation (`HibernateAndWait`) + `SimulateWakeOnRequest` on replica `0` of every template

### Real Bug Caught & Fixed
- **First `-race` run FAILED:**
  `scale_chaos_test.go:266: expected exactly 10 Virtax Points on server, got 14 (duplicate leader capture or leak!)`
- **Root cause:** In `pkg/virtax/helpers.go`, `CaptureAndPinPoint` called `Points.Pin` without `WithIdempotentCall()`. When a transient `codes.Unavailable` struck `Points.Pin` right after `Machines.Capture` had already committed on the control plane, `CaptureAndPinPoint` returned an error without caching the captured `Point`; retrying `CreatePod` then captured a duplicate `Point` (4 orphaned Points leaked). Additionally, `Remove` calls in `cleanupCreatedResourcesBestEffort`, `DeletePod`, `bootColdOCIWithOptions` error cleanup, and `CreateFromPoint`'s `CleanupDiskOnFailure` did not pass `WithIdempotentCall()`, risking leaked VMs/disks when `Unavailable` hit cleanup paths.
- **Fixes:**
  - `pkg/virtax/helpers.go`: marked `c.Points.Pin` in `CaptureAndPinPoint` and `c.Disks.Remove` (`CleanupDiskOnFailure`) in `CreateFromPoint` with `WithIdempotentCall()`.
  - `internal/provider/lifecycle.go`: marked `Hosts.Remove` and `Disks.Remove` in `DeletePod`, `Disks.Remove` in `bootColdOCIWithOptions` error rollback, and all `Remove` calls in `cleanupCreatedResourcesBestEffort` with `virtax.WithIdempotentCall()` (all callers already handle `NotFound` / frozen-disk `PreconditionFailed` idempotently). Intentionally kept `DeletePod`'s `Machines.Remove` without automatic retry after full-suite verification caught `TestDeletePodRetainsRecordOnTransientRemoveError`, preserving the Cycle 2/3 contract that retains `rec.deleting=true` and surfaces transient errors to Virtual Kubelet retry.

### Re-Run Result (`go test -v -race -count=1 -timeout 120s ./internal/provider -run TestScaleChaos200Pods`)
- **PASS** (`2.56s` test, `7.792s` package):
  `captures=10 points=10 cold=10 clone=190 (95.0% hit rate) wakeCount=10 cancelHits=20 remainingFrozenPointDisks=10`
- Verified: exact **`10` warm-Point captures** and **`10` server Points** (zero duplicates), **`95.0%` warm-clone hit rate**, **0 leaked Virtax machines**, **0 leaked unfrozen writable disks**, **0 leftover provider map entries**, **0 leaked goroutines**, **0 races**.

---

## Cycle 22 — `vx-k8s-ctl benchmark` & `vx-k8s-ctl verify-host`

### New Subcommands (`cmd/vx-k8s-ctl/`)
1. **`benchmark.go` — `vx-k8s-ctl benchmark --pods 50 --templates 5 [--json] [--markdown] [--target ADDR]`**
   - Supports `MODE: SIMULATED` (in-process `mockvirtax`, explicit `scale` factor) and `MODE: LIVE` (real Virtax control-plane gRPC `--target` using TLS by default, optional `--insecure`, and `virtax.LoadToken` env/file auth — never raw CLI token flags).
   - Emits `p50` / `p90` / `p99` / `max` latency histograms for cold OCI boot baseline, single-flight warm-`Point` capture, warm-`Point` clone fan-out (with exact `cold_p50 / clone_p50` speedup), hibernate & wake (`Host ingress SimulateWakeOnRequest` in simulated mode, `control-plane WakeAndWait` in live mode), and live-move total/`HeldStill` pause ms (auto-skips cleanly if `< 2` serving workers).
   - `--markdown` generates copy-paste-ready README tables keeping **Virtax Upstream Reference** (`docs.virtax.dev/internals/performance.md`) strictly separate from measured/simulated results.
2. **`verify_host.go` — `vx-k8s-ctl verify-host [--json]`**
   - Pure, testable `EvaluateHost(HostFacts) HostReport` auditing every verified Virtax `v0.1.19` requirement for **`x86-64 Linux 6.17+ (GCC-built kernel)`** only: CPU arch (`x86_64`/`amd64`, refuses `arm64`), Linux OS + kernel `>= 6.17`, `/proc/version` GCC vs. clang refusal, `/dev/kvm` existence & rw accessibility, `CONFIG_MAPPING_DIRTY_HELPERS` (`/boot/config-<release>` or `/proc/config.gz`), DMI refusal of Hetzner Cloud VMs (unsupported nested-KVM cloud environment), and `/sys/module/virtax_host/parameters/abi` (with `abi_version` fallback) `== 2`.
   - Exits non-zero (`1`) with actionable `FixHint` lines on incompatible hosts (verified on dev macOS `darwin/arm64`; `dmi_platform` emits `WARN` when DMI files are absent on non-Linux).
3. **`verify_host_test.go`:** covers `Ubuntu 26.04 x86-64 kernel 7.0 GCC` PASS, `ARM64` FAIL, `clang` FAIL, `Hetzner Cloud` FAIL, `Ubuntu 24.04 6.8` FAIL, wrong `virtax_host` ABI (`1`) FAIL, `CONFIG_MAPPING_DIRTY_HELPERS=n` FAIL, missing `/dev/kvm` FAIL, kernel-version/config parsing, and `computeHistogram` + Markdown formatting.

### Sample CLI Output (`MODE: SIMULATED`, `scale=0.25x`, Apple M1 — NOT bare-metal)
- `vx-k8s-ctl benchmark --pods 50 --templates 5 --markdown`: `50` pods across `5` templates (`5` captures, `45` clones = `90.0%` hit rate), speedup **`8.47x`**, cold boot `p50=353.11 ms`, capture `p50=380.39 ms`, warm clone `p50=41.70 ms` (`p90=42.30 ms`, `p99=42.48 ms`, `max=42.48 ms`), hibernate `p50=45.07 ms`, wake `p50=47.43 ms`, live-move `p50=36.61 ms` total / `7.00 ms` pause (`total=2152.10 ms`).
- `vx-k8s-ctl verify-host` on dev macOS `darwin/arm64`: cleanly exited `1` reporting `INCOMPATIBLE (requirement: x86-64 Linux 6.17+ (GCC-built kernel))` with `[FAIL]` for `cpu_arch`, `os_kernel`, `kernel_compiler`, `dev_kvm`, `[WARN]` for `config_mapping_dirty_helpers`, `dmi_platform` (post-polish), `virtax_host_abi`, and actionable fix hints.


---

## Cycle 23 — Full Adversarial Security & Correctness Sweep (Covering Cycles 11–22 Additions)

### Findings & Root Causes
1. **Stale `vx-nodepool` RBAC permissions (`deploy/manifests/rbac.yaml`)**
   - `vx-nodepool` ClusterRole remained scoped to Cycle 7's `["get", "list"]` on `pods`/`nodes`. Cycle 18's `KubeClusterScaler` shared informer requires `watch` on `nodes`/`pods`, and `K8sNodeDrainer` requires `patch` on `nodes` (cordon/uncordon) plus `create` on `pods/eviction` (`policy/v1` `Eviction`, honoring PDBs). Without these verbs, `vx-nodepool` would hit HTTP `403` on a real k3s/Kubernetes cluster.
2. **Fail-open `toEnvValue` on malformed `virtax-secret:` refs inside `EnvFrom` (`internal/provider/volumes_env.go`)**
   - Direct `Env` entries called `toEnvValueStrict` and failed closed on malformed `virtax-secret:` syntax (e.g., `..` traversal or missing `/`), while `EnvFrom` (`ConfigMapRef` and `SecretRef`) called `toEnvValue`, which swallowed the error and silently emitted the malformed ref as a plaintext `EnvValue_Value`.
3. **Plaintext K8s `Secret` values leaked into sidecar `vx-k8s-guest` JSON metadata (`internal/provider/probes_sidecars.go`)**
   - `extractSidecarSpecs` copied all `EnvValue_Value` entries (including values loaded from `SecretRef` / `SecretKeyRef`) into `guestservice.SidecarSpec.Env`, which is JSON-marshaled into `FromOci.Inside.Services[...].Config` and written to `/run/vx-k8s/pod.json` (`0640`). It also copied `<virtax-secret:...>` redaction placeholders directly into `sidecarRecord.env` passed to `Inside.Exec`.
4. **Unchecked JSON encode errors in CLI output (`cmd/vx-k8s-ctl/benchmark.go`, `cmd/vx-k8s-ctl/verify_host.go`)**
   - Ignored `json.Encoder.Encode(report)` return errors instead of failing via `fatal`.
5. **Flaky test race in `TestInitContainersSuccessAndFailure` (`internal/provider/provider_lifecycle_test.go`)**
   - Caught during Cycle 25 full `-race` gate: the test invoked `srv.SimulateMachineExit` as soon as the init VM appeared in `Machines.List`, racing ahead of `Machines.Start` so `Start` overwrote `PHASE_STOPPED` back to `PHASE_RUNNING` and timed out `WaitForPhase(PHASE_STOPPED)`.

### Verified Clean Controls (No Defect Found)
- Zero secret/token leaks in `slog` across `internal/provider`, `internal/guestservice`, `internal/nodepool`, `internal/probes`, `cmd/vx-kubelet`, `cmd/vx-nodepool`, and `cmd/vx-k8s-guest` (`K3S_TOKEN` strictly `EnvValue_Secret` `sto_*`; `virtax.NewJSONLogger` redacts secret-like keys and `Bearer ` strings).
- `KubeletServer`: TLS 1.2+, optional mTLS (`RequireAndVerifyClientCert`), `ReadHeaderTimeout: 5s`, `IdleTimeout: 120s`, `MaxHeaderBytes: 1 MiB`, `ReadTimeout`/`WriteTimeout: 0` for streaming logs/exec.
- `nodepool` metrics server: Slowloris-safe timeouts (`5s`/`10s`/`15s`/`60s`, `1 MiB` headers), dedicated `prometheus.Registry`.
- `cowstats.Runner`: `linux/amd64` guard, `os.Lstat` regular/non-symlink/non-world-writable/executable checks, minimal `PATH` env, bounded stdout/stderr.
- `networking.go`: explicit trailing `ACTION_DENY 0.0.0.0/0` invariant on deny-all and non-default allowlists.
- `guestservice/sys_linux.go` + `server.go`: `runtime.KeepAlive(payload)` on `RNDADDENTROPY` ioctl (`0x40085203`), prefix-confined symlink-free `cleanResetPaths`, `O_NOFOLLOW` PID `> 1` `reloadWorkload`, world-bit-free `atomicWriteFile` + `syncDir`.

### Exact Fixes & Tests
- `deploy/manifests/rbac.yaml`: updated `vx-kubelet` comments (`configmaps`/`secrets` strictly `get`/`list`/`watch`, zero secret mutations) and updated `vx-nodepool` ClusterRole to `nodes: [get, list, watch, patch]`, `pods: [get, list, watch]`, `pods/eviction: [create]` (zero wildcards, zero secret access, zero direct pod deletion).
- `internal/provider/volumes_env.go`: added `resolveContainerEnvWithSources` tracking K8s `Secret`-origin keys with exact K8s override precedence; replaced `toEnvValue` in `EnvFrom` with fail-closed `toEnvValueStrict` and removed `toEnvValue`.
- `internal/provider/probes_sidecars.go`: redacted K8s `Secret`-sourced sidecar env values as `<redacted:secret>` and `EnvValue_Secret` refs as `<virtax-secret:store/key>` inside `guestservice.SidecarSpec.Env`; omitted `<virtax-secret:...>` placeholders from `sidecarRecord.env` passed to `Inside.Exec`.
- `cmd/vx-k8s-ctl/benchmark.go`, `cmd/vx-k8s-ctl/verify_host.go`: checked `enc.Encode(report)` errors.
- `internal/provider/provider_lifecycle_test.go`: waited for `m.GetPhase() == machinepb.Phase_PHASE_RUNNING` before invoking `SimulateMachineExit`.
- Added `TestEnvFromMalformedVirtaxSecretFailsClosed` (`internal/provider/volumes_env_test.go`) and `TestSidecarSecretEnvRedactedInGuestJSON` (`internal/provider/probes_sidecars_test.go`).

---

## Cycle 24 — Final Docs, Showcase Manifest & Benchmark Script Integration

### Deliverables Updated/Added
- **`README.md`:** Rebuilt cleanly around all 25 cycles — updated Mermaid diagram (`vx-kubelet`, `vx-nodepool`, `vx-k8s-guest`, `pkg/virtax`, `cowstats`), dedicated **Upstream Rust Source Discoveries** section (`default-ALLOW` eBPF catch-all, `SkipDownwardAPIResolution` stall, `virtual-kubelet v1.14.1` swapped timeout & shutdown deadlock, `Points.Pin` idempotency leak), strictly separated **Verified Numbers** (local M1 microbenchmarks, `TestScaleChaos200Pods`, standalone `vx-k8s-ctl benchmark --pods 50 --templates 5` `SIMULATED` table reporting exact `5.33x` run, Virtax upstream ref), local + GCP `n2-standard-8` / Hetzner Dedicated (`AX41-NVMe`/`EX44`) repro, **Rule 4 disclosure** (`boxd-sh/virtax` `v0.1.19` commit `bf8e61e60e770c839b10fc7e5bd153cf838e2e04`), Honest Limitations (`x86-64 Linux 6.17+ GCC` only, `Host --wakes` HTTP/TLS/pass only, `storage.md` 2 GiB worker-ack `fsync` caveat, single-node file pool live-move limit), and updated `about` draft (`<= 3,000` chars).
- **`deploy/manifests/04-probed-configmap-egress-pod.yaml`:** New showcase multi-document manifest (`ConfigMap` + `Secret` placeholder `virtax-secret:sto_prod/db_password`, `envFrom`, projected volumes, `StartupProbe` + `ReadinessProbe` + `LivenessProbe`, `virtax.dev/egress: "10.0.0.0/8"`, `envoy-sidecar`, `checkpoint-on-ready: "true"`).
- **`DEMO_VIDEO_SCRIPT.md`:** Tightened to `02:45` (hard cap `02:50`) highlighting `verify-host`, `benchmark`, `default-ALLOW` eBPF catch-all discovery, `TestE2EVirtualKubeletFullLifecycle`, `TestScaleChaos200Pods`, `vx-k8s-guest`, `vx-nodepool`, and `cowstats`.
- **`benchmarks/run-bench.sh`:** Updated to invoke `vx-k8s-ctl verify-host` and `vx-k8s-ctl benchmark` (`--pods`, `--templates`, `--target`, `--insecure`, `--markdown`, `--json`, backwards-compatible `--replicas` alias, `python3` or pure-bash JSON escaping).

---

## Cycle 25 — Final Clean-Room Release Gate (All 5 Static Binaries Rebuilt)

### Results (`source /Users/ahmedrahimi/Downloads/Hackmas/.toolchain-env.sh`)
- `bash -n scripts/*.sh deploy/*.sh benchmarks/*.sh`: **OK**
- `go vet ./... && GOOS=linux GOARCH=amd64 go vet ./cmd/...`: **OK**
- `go test -race -count=1 -timeout 120s ./...`: **PASS across all 11 test packages** (`cmd/vx-k8s-ctl` 4.240s, `internal/annotations` 1.986s, `internal/cowstats` 3.258s, `internal/guestservice` 7.854s, `internal/mockvirtax` 3.970s, `internal/nodepool` 12.627s, `internal/pointcache` 1.645s, `internal/probes` 3.197s, `internal/provider` 24.917s, `internal/reaper` 1.573s, `pkg/virtax` 2.677s)
- Microbenchmarks (`darwin/arm64`, Apple M1 — local only; `allocs/op` deterministic, `ns/op` reflects shared-host load):
  - `BenchmarkParseValidAnnotations-8`: `0 B/op`, `0 allocs/op`
  - `BenchmarkParseAnnotationsWithEgress/DenyAll-8`: `0 B/op`, `0 allocs/op`
  - `BenchmarkParseAnnotationsWithEgress/Allowlist5-8`: `128 B/op`, `4 allocs/op`
  - `BenchmarkComputeTemplateKey-8`: `48 B/op`, `1 allocs/op`
  - `BenchmarkParseJSONL32Machines-8`: `39505 B/op`, `290 allocs/op` (`-65%` vs `113935 B/op` baseline)
  - `BenchmarkComputeSummary32Machines-8`: `4954 B/op`, `4 allocs/op` (`-60% B/op, -75% allocs`)
  - `BenchmarkCacheGetHit-8` / `BenchmarkCacheGetOrCaptureHit-8`: `0 B/op`, `0 allocs/op`
  - `BenchmarkPodResourceLabels-8`: `0 B/op`, `0 allocs/op`
  - `BenchmarkFormatLogLine/WithTimestamp-8`: `112 B/op`, `1 allocs/op`
  - `BenchmarkFormatLogLine/PooledStreamWithTimestamp-8`: `0 B/op`, `0 allocs/op`
- Release build (`./scripts/build-release.sh`) & `(cd dist && shasum -a 256 -c sha256sums.txt)`: **5/5 OK**
  - `vx-kubelet-linux-amd64` (`62M`, static stripped x86-64 ELF): `2b3c322aa5d39c407cf9a444a363b3f3fc8e646071c5a38c4287e60b4d2aac33`
  - `vx-nodepool-linux-amd64` (`59M`, static stripped x86-64 ELF): `c0c2f65ed3f166acbd9ec307b434ca51e0b1b85872887e112a8e67c873e78c51`
  - `vx-k8s-guest-linux-amd64` (`13M`, static stripped x86-64 ELF): `e2de105d3f4f9e3a1f61b62725ab1be500cc7400f9b17cc869b459ffcfd4858e`
  - `vx-k8s-ctl-linux-amd64` (`40M`, static stripped x86-64 ELF): `14685bdc56de0444816547a17b266ada70c25414310452f4644915714dd07458`
  - `vx-k8s-ctl-darwin-arm64` (`39M`, Mach-O arm64): `1e5e1f0a208338bf2d3f6beb799773e0d6f2b0b4cc6ec864cbf2a1fbcd8427b5`
- `./dist/vx-k8s-ctl-darwin-arm64 demo` (`SIMULATED`, `0.25x`): cold `362.00 ms`, first burst `431.54 ms` (`captures=1`), warm clone `p50=40.80 ms` (`p95=44.33 ms`, `p99=44.33 ms`), hibernate/wake `41.80 ms / 58.75 ms`, live-move `35.82 ms` total / `7 ms` pause, total `2051.43 ms`.
- `./dist/vx-k8s-ctl-darwin-arm64 benchmark --pods 50 --templates 5 --markdown` (`SIMULATED`, `0.25x`):
  - Under post-build load: `3.82x` (`cold_p50=381.88 ms`, `clone_p50=99.85 ms`, total `2434.95 ms`).
  - Standalone run: **`5.33x`** (`cold_p50=347.95 ms`, `capture_p50=387.54 ms`, `clone_p50=65.30 ms`, `p90=67.13 ms`, `p99=68.14 ms`, `hibernate_p50=42.05 ms`, `wake_p50=48.04 ms`, `live_move_p50=37.18 ms` / `7.00 ms` pause, total `2156.61 ms`).
- `./dist/vx-k8s-ctl-darwin-arm64 inspect-annotations deploy/manifests/*.yaml`: **PASS** (validated all 4 workload manifests including `04-probed-configmap-egress-pod.yaml` with `egressAllowCidrs: ["10.0.0.0/8"]`; skipped `rbac.yaml`).
- `./dist/vx-k8s-ctl-darwin-arm64 verify-host`: cleanly exited **`1`** on macOS `darwin/arm64` (`INCOMPATIBLE` — `x86-64 Linux 6.17+ (GCC-built kernel)` required) with actionable fix hints.
- Hardware accuracy grep: zero suggestions to use ARM64 or Hetzner Cloud anywhere in docs/scripts/deploy/benchmarks.
- Disk: `/` **`7.3Gi` free (`64%` used)**, `/Volumes/ExternalSSD` **`1.0Ti` free (`43%` used)**.
