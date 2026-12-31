// Package virtax provides an idiomatic Go client SDK for the Virtax v0.1.19
// gRPC control plane API.
//
// Virtax ships official Rust, TypeScript, and Python SDKs, leaving Go—the
// language of Kubernetes controllers and operators—without a first-party SDK.
// This package wraps the generated protobuf and gRPC stubs under
// github.com/Arag0n1421/vx-k8s/api/gen with:
//
//   - Functional client options for bearer token auth, TLS/mTLS or explicit
//     intra-cluster plaintext, structured slog logging, and HTTP/2 keepalives
//     tuned for long-lived Cluster/Events watch streams.
//   - Bounded unary retries with full jitter strictly limited to idempotent
//     RPCs (or calls explicitly marked with WithIdempotentCall).
//   - Typed sentinel errors and gRPC status mapping preserving decoded proto
//     error details.
//   - High-level lifecycle helpers matching Virtax's snapshot/fork primitives:
//     CreateFromPoint, CaptureAndPinPoint, HibernateAndWait, WakeAndWait,
//     LiveMoveAndMeasure, WatchClusterEvents (with monotonic Raft-index cursor
//     resumption), ExecInMachine, and StreamLogs.
//
// Every RPC and helper requires an explicit context.Context and never panics
// on missing or nil server responses.
package virtax
