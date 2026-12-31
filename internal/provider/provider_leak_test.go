package provider

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/internal/nodepool"
	corev1 "k8s.io/api/core/v1"
)

type staticScaler struct{}

func (staticScaler) PendingPods(context.Context) (int, error)  { return 0, nil }
func (staticScaler) ReadyWorkers(context.Context) (int, error) { return 0, nil }

func TestNoGoroutineLeakOnStartAndStop(t *testing.T) {
	// Warm up runtime pool before snapshotting baseline goroutine count.
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	client, err := srv.Client()
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}

	p, err := New(Config{
		Client:            client,
		Zone:              "leak-check",
		PollInterval:      5 * time.Millisecond,
		ReaperInterval:    15 * time.Millisecond,
		ReconcileInterval: 30 * time.Millisecond,
		EventWorkers:      4,
	})
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}

	as, err := nodepool.New(nodepool.Config{
		Client:         client,
		Scaler:         staticScaler{},
		PoolName:       "leak-pool",
		MinWorkers:     0,
		MaxWorkers:     2,
		ReconcileEvery: 20 * time.Millisecond,
		PollInterval:   5 * time.Millisecond,
	})
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}

	sockDir, err := os.MkdirTemp("/tmp", "vxl-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(sockDir)

	gs, err := guestservice.New(guestservice.Config{
		SocketPath: filepath.Join(sockDir, "guest.sock"),
		StateDir:   filepath.Join(t.TempDir(), "state"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := gs.Start(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var bg sync.WaitGroup
	bg.Add(2)
	go func() {
		defer bg.Done()
		p.RunReaper(ctx)
	}()
	go func() {
		defer bg.Done()
		as.Run(ctx)
	}()
	p.NotifyPods(ctx, func(_ *corev1.Pod) {})
	p.NotifyNodeStatus(ctx, func(_ *corev1.Node) {})
	if _, _, err := p.StartMetricsServer(ctx, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	pod := newTestPod("default", "leak-pod", "ghcr.io/demo/leak:v1", map[string]string{
		annotations.HibernateAfter: "10s",
	})
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	srv.Faults.DropActiveEventsStreams()
	time.Sleep(40 * time.Millisecond)
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatal(err)
	}

	// Shut everything down cleanly.
	cancel()
	p.Wait()
	bg.Wait()
	gs.GracefulStop()
	_ = client.Close()
	srv.Close()

	// Allow gRPC HTTP/2 and net/http server close goroutines to unwind.
	deadline := time.Now().Add(2 * time.Second)
	var after int
	for time.Now().Before(deadline) {
		runtime.GC()
		after = runtime.NumGoroutine()
		if after <= before+2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if after > before+2 {
		buf := make([]byte, 16*1024)
		n := runtime.Stack(buf, true)
		t.Fatalf("goroutine leak detected: before=%d after=%d\n%s", before, after, string(buf[:n]))
	}
}
