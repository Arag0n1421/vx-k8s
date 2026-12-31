package probes

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestNormalizeSpecDefaults(t *testing.T) {
	spec := NormalizeSpec(&corev1.Probe{})
	if spec.Period != 10*time.Second {
		t.Fatalf("period=%v, want 10s", spec.Period)
	}
	if spec.Timeout != 1*time.Second {
		t.Fatalf("timeout=%v, want 1s", spec.Timeout)
	}
	if spec.SuccessThreshold != 1 || spec.FailureThreshold != 3 {
		t.Fatalf("thresholds=(%d,%d), want (1,3)", spec.SuccessThreshold, spec.FailureThreshold)
	}
	if spec.InitialDelay != 0 {
		t.Fatalf("delay=%v, want 0", spec.InitialDelay)
	}
}

func TestExecProbeSuccessFailureThresholdAndCancellation(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	dk, err := client.Disks.FromImage(ctx, &diskpb.FromImageRequest{Image: "ghcr.io/demo/probe:v1"})
	if err != nil {
		t.Fatal(err)
	}
	mc, err := client.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()}); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, _ *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		n := calls.Add(1)
		if n == 1 {
			return nil, []byte("warming"), 1, nil
		}
		return []byte("ok"), nil, 0, nil
	})

	r := NewRunner(Config{Client: client})
	target := Target{
		MachineID: mc.GetId(),
		Container: corev1.Container{Name: "app"},
		ProbeName: "readiness",
	}
	spec := Spec{
		Handler:          corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/check"}}},
		InitialDelay:     25 * time.Millisecond,
		Period:           10 * time.Millisecond,
		Timeout:          500 * time.Millisecond,
		SuccessThreshold: 2,
		FailureThreshold: 3,
	}
	start := time.Now()
	if err := r.waitForSuccessSpec(ctx, target, spec); err != nil {
		t.Fatalf("waitForSuccessSpec failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Fatalf("expected InitialDelay to be honored, elapsed=%v", elapsed)
	}
	// 1 fail + 2 consecutive passes = 3 calls.
	if got := calls.Load(); got != 3 {
		t.Fatalf("exec probe calls=%d, want 3", got)
	}

	// Always-failing exec exhausts FailureThreshold.
	calls.Store(0)
	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, _ *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		calls.Add(1)
		return nil, []byte("still broken"), 2, nil
	})
	spec.InitialDelay = 0
	spec.FailureThreshold = 2
	if err := r.waitForSuccessSpec(ctx, target, spec); err == nil {
		t.Fatal("expected error after exhausting FailureThreshold")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before failure, got %d", got)
	}
}

func TestTCPAndHTTPGetProbesHeadersNoRedirectAndNamedPort(t *testing.T) {
	// TCP probe with injectable DialFunc + named port resolution.
	var dialedAddr string
	var closed atomic.Bool
	r := NewRunner(Config{
		DialFunc: func(_ context.Context, network, addr string) (net.Conn, error) {
			dialedAddr = network + ":" + addr
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return &closeTrackingConn{Conn: c1, closed: &closed}, nil
		},
	})
	container := corev1.Container{
		Name:  "web",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
	}
	res := r.CheckOnce(context.Background(), Target{PodIP: "10.244.0.10", Container: container}, Spec{
		Handler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("http")}},
		Timeout: 200 * time.Millisecond,
	})
	if !res.Success {
		t.Fatalf("expected TCP probe success, got %+v", res)
	}
	if dialedAddr != "tcp:10.244.0.10:8080" || !closed.Load() {
		t.Fatalf("dialed=%q closed=%v, want tcp:10.244.0.10:8080 and closed=true", dialedAddr, closed.Load())
	}

	// Failing TCP dial.
	rFail := NewRunner(Config{
		DialFunc: func(_ context.Context, _, _ string) (net.Conn, error) {
			return nil, errors.New("connection refused")
		},
	})
	if res := rFail.CheckOnce(context.Background(), Target{PodIP: "10.244.0.10", Container: container}, Spec{
		Handler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8080)}},
		Timeout: 200 * time.Millisecond,
	}); res.Success {
		t.Fatal("expected TCP probe failure on dial error")
	}

	// HTTPGet probe verifying custom headers, Host header override, query string,
	// and 3xx redirect treated as pass without following redirect!
	var (
		gotHost    string
		gotCustom  string
		gotQuery   string
		redirected atomic.Bool
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/redirect-target" {
			redirected.Store(true)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		gotHost = req.Host
		gotCustom = req.Header.Get("X-Probe")
		gotQuery = req.URL.RawQuery
		if req.URL.Path == "/healthz" {
			w.Header().Set("Location", "/redirect-target")
			w.WriteHeader(http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer ts.Close()

	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	portNum, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	rHTTP := NewRunner(Config{})
	httpRes := rHTTP.CheckOnce(context.Background(), Target{PodIP: u.Hostname(), Container: container}, Spec{
		Handler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/healthz?check=deep",
				Port: intstr.FromInt32(int32(portNum)),
				HTTPHeaders: []corev1.HTTPHeader{
					{Name: "Host", Value: "custom.virtax.local"},
					{Name: "X-Probe", Value: "vx-k8s"},
				},
			},
		},
		Timeout: 500 * time.Millisecond,
	})
	if !httpRes.Success {
		t.Fatalf("expected 302 HTTPGet probe to pass, got %+v", httpRes)
	}
	if redirected.Load() {
		t.Fatal("HTTPGet probe must NOT follow redirects")
	}
	if gotHost != "custom.virtax.local" || gotCustom != "vx-k8s" || gotQuery != "check=deep" {
		t.Fatalf("unexpected headers/query: host=%q custom=%q query=%q", gotHost, gotCustom, gotQuery)
	}

	badRes := rHTTP.CheckOnce(context.Background(), Target{PodIP: u.Hostname(), Container: container}, Spec{
		Handler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/unhealthy",
				Port: intstr.FromInt32(int32(portNum)),
			},
		},
		Timeout: 500 * time.Millisecond,
	})
	if badRes.Success {
		t.Fatal("expected 503 HTTPGet probe to fail")
	}
}

func TestWatchLivenessTriggersFailureThresholdAndStopsCleanly(t *testing.T) {
	before := runtime.NumGoroutine()

	var attempts atomic.Int32
	r := NewRunner(Config{
		DialFunc: func(_ context.Context, _, _ string) (net.Conn, error) {
			attempts.Add(1)
			return nil, errors.New("down")
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	triggered := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watchLivenessSpec(ctx, Target{PodIP: "10.244.0.5", Container: corev1.Container{Name: "app"}}, Spec{
			Handler:          corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(80)}},
			Period:           10 * time.Millisecond,
			Timeout:          100 * time.Millisecond,
			FailureThreshold: 2,
		}, WatchCallbacks{
			OnFailureThreshold: func(_ context.Context, _ Result) {
				select {
				case triggered <- struct{}{}:
				default:
				}
			},
		})
	}()

	select {
	case <-triggered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for liveness failure threshold")
	}
	if attempts.Load() < 2 {
		t.Fatalf("expected >= 2 attempts before trigger, got %d", attempts.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WatchLiveness did not exit promptly after context cancel")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: before=%d after=%d", before, runtime.NumGoroutine())
}

type closeTrackingConn struct {
	net.Conn
	closed *atomic.Bool
}

func (c *closeTrackingConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}
