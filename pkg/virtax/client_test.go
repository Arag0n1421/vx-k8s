package virtax_test

import (
	"context"
	"crypto/tls"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	commonpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/common"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewValidation(t *testing.T) {
	t.Parallel()

	if _, err := virtax.New(""); !errors.Is(err, virtax.ErrMissingTarget) {
		t.Fatalf("empty target: got %v, want ErrMissingTarget", err)
	}
	if _, err := virtax.New("127.0.0.1:7400", virtax.WithInsecure(), virtax.WithTLSConfig(&tls.Config{})); !errors.Is(err, virtax.ErrConflictingTLS) {
		t.Fatalf("conflicting TLS: got %v, want ErrConflictingTLS", err)
	}
	if _, err := virtax.New("127.0.0.1:7400", virtax.WithInsecure(), virtax.WithToken("   ")); !errors.Is(err, virtax.ErrEmptyToken) {
		t.Fatalf("empty token: got %v, want ErrEmptyToken", err)
	}
}

func TestBearerTokenAuthAndSentinelErrors(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer(mockvirtax.WithBearerToken("secret-tok"))
	defer srv.Close()

	// Unauthenticated client should get ErrUnauthenticated.
	unauth, err := virtax.New(srv.Addr(), virtax.WithInsecure(), virtax.WithContextDialer(srv.DialContext()))
	if err != nil {
		t.Fatalf("new unauth client: %v", err)
	}
	defer unauth.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := unauth.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{}); !virtax.IsUnauthenticated(err) {
		t.Fatalf("unauth version: got %v, want IsUnauthenticated", err)
	}

	// Authenticated client succeeds and maps NotFound properly.
	auth, err := srv.Client()
	if err != nil {
		t.Fatalf("new auth client: %v", err)
	}
	defer auth.Close()

	ver, err := auth.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{})
	if err != nil {
		t.Fatalf("auth version failed: %v", err)
	}
	if ver.GetRules() != 9 {
		t.Fatalf("unexpected rules version: got %d, want 9", ver.GetRules())
	}

	_, err = auth.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: "mch_missing"})
	if !virtax.IsNotFound(err) {
		t.Fatalf("missing machine: got %v, want IsNotFound", err)
	}
	var vxErr *virtax.Error
	if !errors.As(err, &vxErr) || vxErr.Code != codes.NotFound {
		t.Fatalf("expected *virtax.Error with NotFound, got %#v", err)
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.NotFound {
		t.Fatalf("status.FromError failed: ok=%v st=%v", ok, st)
	}
}

func TestRetryPolicyIdempotentVsMutating(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	var jitterCalls atomic.Int32
	policy := virtax.RetryPolicy{
		MaxAttempts:    4,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Multiplier:     2.0,
		JitterFn: func(max time.Duration) time.Duration {
			jitterCalls.Add(1)
			return max
		},
	}

	client, err := srv.Client(virtax.WithRetryPolicy(policy))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Idempotent RPC (Cluster/Version) retries transient Unavailable and succeeds.
	srv.Faults.InjectUnavailable("/virtax.control.cluster.Cluster/Version", 2)
	if _, err := client.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{}); err != nil {
		t.Fatalf("expected Version to succeed after retries, got %v", err)
	}
	if got := jitterCalls.Load(); got != 2 {
		t.Fatalf("expected 2 retry sleeps, got %d", got)
	}

	// Non-idempotent mutating RPC (Disk/Create) must NOT retry by default.
	jitterCalls.Store(0)
	srv.Faults.InjectUnavailable("/virtax.control.disk.Disk/Create", 1)
	if _, err := client.Disks.Create(ctx, &diskpb.CreateRequest{Size: 1024}); !virtax.IsUnavailable(err) {
		t.Fatalf("expected mutating Create to fail immediately with Unavailable, got %v", err)
	}
	if got := jitterCalls.Load(); got != 0 {
		t.Fatalf("expected 0 retries on mutating Create, got %d", got)
	}

	// WithIdempotentCall explicitly opts a single mutating call in.
	if _, err := client.Disks.Create(ctx, &diskpb.CreateRequest{Size: 1024}, virtax.WithIdempotentCall()); err != nil {
		t.Fatalf("expected WithIdempotentCall retry to succeed, got %v", err)
	}

	// Non-retryable code (NotFound) must not trigger retry sleeps even on Get.
	jitterCalls.Store(0)
	_, err = client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: "mch_nope"})
	if !virtax.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if got := jitterCalls.Load(); got != 0 {
		t.Fatalf("expected 0 retries on NotFound, got %d", got)
	}

	// Exhausting MaxAttempts returns wrapped ErrUnavailable.
	srv.Faults.InjectUnavailable("/virtax.control.cluster.Cluster/Totals", 10)
	_, err = client.Cluster.Totals(ctx, &clustercontrolpb.TotalsRequest{})
	if !virtax.IsUnavailable(err) || !virtax.IsRetryable(err) {
		t.Fatalf("expected retryable Unavailable, got %v", err)
	}
}

func TestRetryStopsOnContextCancel(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	policy := virtax.RetryPolicy{
		MaxAttempts:    5,
		InitialBackoff: 200 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
		Multiplier:     2.0,
		JitterFn:       func(max time.Duration) time.Duration { return max },
	}
	client, err := srv.Client(virtax.WithRetryPolicy(policy))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer client.Close()

	srv.Faults.InjectUnavailable("/virtax.control.cluster.Cluster/Version", 5)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = client.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{})
	elapsed := time.Since(start)

	if !errors.Is(err, virtax.ErrDeadlineExceeded) {
		t.Fatalf("expected ErrDeadlineExceeded, got %v", err)
	}
	if elapsed > 180*time.Millisecond {
		t.Fatalf("retry sleep ignored ctx cancellation, took %s", elapsed)
	}
}

func TestTCPServerConnection(t *testing.T) {
	t.Parallel()

	srv, err := mockvirtax.NewTCPServer("127.0.0.1:0", mockvirtax.WithBearerToken("tcp-tok"))
	if err != nil {
		t.Fatalf("NewTCPServer: %v", err)
	}
	defer srv.Close()

	client, err := srv.Client()
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	totals, err := client.Cluster.Totals(ctx, &clustercontrolpb.TotalsRequest{})
	if err != nil {
		t.Fatalf("Totals: %v", err)
	}
	if totals.GetWorkers() != 2 {
		t.Fatalf("expected 2 workers, got %d", totals.GetWorkers())
	}
}

func TestErrorSentinelsLayerDepthAndNotGiven(t *testing.T) {
	t.Parallel()

	depthStatus := status.Error(codes.FailedPrecondition, "copy-on-write layer depth 9 exceeds maximum 8")
	depthErr := virtax.WrapError("/virtax.control.machine.Machine/Capture", depthStatus)
	if !virtax.IsLayerDepthExceeded(depthErr) {
		t.Fatalf("expected IsLayerDepthExceeded=true, got %v", depthErr)
	}
	if !virtax.IsPreconditionFailed(depthErr) {
		t.Fatalf("expected ErrLayerDepthExceeded to also satisfy IsPreconditionFailed, got %v", depthErr)
	}

	ngSt, err := status.New(codes.InvalidArgument, "missing required field").WithDetails(&commonpb.NotGiven{Field: "disk"})
	if err != nil {
		t.Fatal(err)
	}
	ngErr := virtax.WrapError("/virtax.control.machine.Machine/Create", ngSt.Err())
	if !virtax.IsNotGiven(ngErr) {
		t.Fatalf("expected IsNotGiven=true, got %v", ngErr)
	}
	if !errors.Is(ngErr, virtax.ErrInvalidArgument) {
		t.Fatalf("expected ErrNotGiven to also satisfy ErrInvalidArgument, got %v", ngErr)
	}
}
