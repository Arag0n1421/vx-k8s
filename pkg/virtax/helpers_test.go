package virtax_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"google.golang.org/grpc"
)

func createRunningTestMachine(t *testing.T, ctx context.Context, c *virtax.Client, name string) (machineID, diskID, netID string) {
	t.Helper()

	nw, err := c.Networks.Create(ctx, &networkpb.CreateRequest{
		Described: &machinepb.Described{Name: strPtr("net-" + name)},
	})
	if err != nil {
		t.Fatalf("create network: %v", err)
	}
	dk, err := c.Disks.FromImage(ctx, &diskpb.FromImageRequest{
		Image: "ghcr.io/example/app:latest",
	})
	if err != nil {
		t.Fatalf("create disk: %v", err)
	}
	mc, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Oci{
				Oci: &machinepb.FromOci{
					Disk: dk.GetId(),
					Size: &machinepb.Size{Cpus: 2, Memory: 2 << 30},
				},
			},
		},
		Described: &machinepb.Described{Name: strPtr(name)},
		Devices: []*machinepb.Device{
			{
				Kind: &machinepb.Device_Net{
					Net: &machinepb.NetDevice{Name: "eth0", Network: nw.GetId()},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("create machine: %v", err)
	}
	if _, err := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()}); err != nil {
		t.Fatalf("start machine: %v", err)
	}
	return mc.GetId(), dk.GetId(), nw.GetId()
}

func TestCapturePinAndCreateFromPoint(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	srcID, srcDiskID, netID := createRunningTestMachine(t, ctx, c, "base")

	pt, err := c.CaptureAndPinPoint(ctx, virtax.CaptureAndPinRequest{
		MachineID: srcID,
		Name:      "warm-snap",
		Labels:    map[string]string{"role": "template"},
		Tags:      []string{"pinned"},
	})
	if err != nil {
		t.Fatalf("CaptureAndPinPoint: %v", err)
	}
	if !pt.GetReady() || pt.GetPinned() == nil || pt.GetPinned().GetWorkers() != 2 {
		t.Fatalf("expected ready point pinned to 2 workers, got %+v", pt)
	}

	// Fork using CopyFromDiskID automatically.
	fork, err := c.CreateFromPoint(ctx, virtax.CreateFromPointRequest{
		PointID:        pt.GetId(),
		CopyFromDiskID: srcDiskID,
		Name:           "fork-1",
		Labels:         map[string]string{"env": "dev"},
		Devices: []*machinepb.Device{
			{
				Kind: &machinepb.Device_Net{
					Net: &machinepb.NetDevice{Name: "eth0", Network: netID},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateFromPoint: %v", err)
	}
	if fork.GetFrom() != pt.GetId() || fork.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("unexpected fork state: from=%q phase=%s", fork.GetFrom(), fork.GetPhase())
	}
}

func TestCreateFromPointCleanupOnFailure(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dk, err := c.Disks.Create(ctx, &diskpb.CreateRequest{Size: 1 << 30})
	if err != nil {
		t.Fatalf("disk create: %v", err)
	}

	_, err = c.CreateFromPoint(ctx, virtax.CreateFromPointRequest{
		PointID:              "pnt_missing",
		CopyFromDiskID:       dk.GetId(),
		CleanupDiskOnFailure: true,
	})
	if !virtax.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}

	list, err := c.Disks.List(ctx, &diskpb.ListRequest{})
	if err != nil {
		t.Fatalf("disk list: %v", err)
	}
	if len(list.GetDisks()) != 1 {
		t.Fatalf("expected copied orphan disk to be cleaned up, got %d disks", len(list.GetDisks()))
	}
}

func TestHibernateWakeAndLiveMove(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.05)),
	)
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mcID, _, _ := createRunningTestMachine(t, ctx, c, "mover")

	hib, err := c.HibernateAndWait(ctx, mcID, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("HibernateAndWait: %v", err)
	}
	if hib.GetPhase() != machinepb.Phase_PHASE_HIBERNATED {
		t.Fatalf("want HIBERNATED, got %s", hib.GetPhase())
	}
	// Idempotent repeat call.
	if _, err := c.HibernateAndWait(ctx, mcID, 5*time.Millisecond); err != nil {
		t.Fatalf("idempotent HibernateAndWait: %v", err)
	}

	awake, err := c.WakeAndWait(ctx, mcID, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("WakeAndWait: %v", err)
	}
	if awake.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("want RUNNING, got %s", awake.GetPhase())
	}
	// Idempotent repeat call.
	if _, err := c.WakeAndWait(ctx, mcID, 5*time.Millisecond); err != nil {
		t.Fatalf("idempotent WakeAndWait: %v", err)
	}

	target := "worker-2"
	if awake.GetOn() == "worker-2" {
		target = "worker-1"
	}
	res, err := c.LiveMoveAndMeasure(ctx, mcID, target, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("LiveMoveAndMeasure: %v", err)
	}
	if res.FromNode == res.ToNode || res.ToNode != target {
		t.Fatalf("unexpected move nodes: from=%q to=%q want=%q", res.FromNode, res.ToNode, target)
	}
	if res.PauseDuration <= 0 {
		t.Fatalf("expected positive PauseDuration from Moving stream, got %s (progress=%d)", res.PauseDuration, len(res.Progress))
	}
	if res.Rounds < 2 {
		t.Fatalf("expected at least 2 copy rounds, got %d", res.Rounds)
	}
}

func TestWatchClusterEventsReconnectAndDedup(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Seed 2 events before starting watch.
	if _, err := c.Networks.Create(ctx, &networkpb.CreateRequest{}); err != nil {
		t.Fatalf("seed net 1: %v", err)
	}
	if _, err := c.Networks.Create(ctx, &networkpb.CreateRequest{}); err != nil {
		t.Fatalf("seed net 2: %v", err)
	}

	// Force the first two event streams to drop mid-flight.
	srv.Faults.DropNextEventsStreams(2)

	var (
		mu         sync.Mutex
		seen       []uint64
		reconnects atomic.Int32
		watchDone  = make(chan error, 1)
	)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	go func() {
		watchDone <- c.WatchClusterEvents(watchCtx, virtax.WatchOptions{
			InitialBackoff: 5 * time.Millisecond,
			MaxBackoff:     20 * time.Millisecond,
			OnReconnect: func(_ uint64, _ int, _ error) {
				reconnects.Add(1)
			},
		}, func(ev *clustercontrolpb.Event) error {
			mu.Lock()
			seen = append(seen, ev.GetAt())
			count := len(seen)
			mu.Unlock()
			if count >= 4 {
				cancelWatch()
			}
			return nil
		})
	}()

	// Emit 2 more live events while watch reconnects.
	time.Sleep(30 * time.Millisecond)
	if _, err := c.Networks.Create(ctx, &networkpb.CreateRequest{}); err != nil {
		t.Fatalf("live net 3: %v", err)
	}
	if _, err := c.Networks.Create(ctx, &networkpb.CreateRequest{}); err != nil {
		t.Fatalf("live net 4: %v", err)
	}

	err = <-watchDone
	if !errors.Is(err, virtax.ErrCanceled) {
		t.Fatalf("expected watch cancellation error, got %v", err)
	}
	if reconnects.Load() < 2 {
		t.Fatalf("expected at least 2 reconnects, got %d", reconnects.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 4 {
		t.Fatalf("expected 4 unique sequential events, got %v", seen)
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] != seen[i-1]+1 {
			t.Fatalf("events not strictly contiguous/deduped: %v", seen)
		}
	}
}

func TestExecInMachineAndStreamLogs(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	srv.SetExecHandler(func(_ context.Context, mc *clusterpb.Placed, start *insidepb.ExecStart, stdin []byte) ([]byte, []byte, int32, error) {
		out := append([]byte(mc.GetName()+":"+start.GetExec().GetCommand()[0]+":"), stdin...)
		return out, []byte("warn: test\n"), 7, nil
	})

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mcID, _, _ := createRunningTestMachine(t, ctx, c, "worker-box")

	res, err := c.ExecInMachine(ctx, mcID, []string{"echo"}, virtax.ExecOptions{
		Stdin:   []byte("hello-virtax"),
		Cwd:     "/tmp",
		Env:     map[string]string{"FOO": "bar"},
		Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("ExecInMachine: %v", err)
	}
	if string(res.Stdout) != "worker-box:echo:hello-virtax" {
		t.Fatalf("unexpected stdout: %q", res.Stdout)
	}
	if string(res.Stderr) != "warn: test\n" {
		t.Fatalf("unexpected stderr: %q", res.Stderr)
	}
	if res.ExitCode != 7 {
		t.Fatalf("unexpected exit code: got %d, want 7", res.ExitCode)
	}

	srv.AppendMachineLog(mcID, insidepb.Line_STREAM_OUTPUT, "boot ok")
	srv.AppendMachineLog(mcID, insidepb.Line_STREAM_ERRORS, "minor notice")

	var lines []string
	err = c.StreamLogs(ctx, mcID, virtax.StreamLogsOptions{Tail: 2}, func(l *insidepb.Line) error {
		lines = append(lines, l.GetLine())
		return nil
	})
	if err != nil {
		t.Fatalf("StreamLogs: %v", err)
	}
	if len(lines) != 2 || lines[0] != "boot ok" || lines[1] != "minor notice" {
		t.Fatalf("unexpected logs: %v", lines)
	}

	// Handler error stops StreamLogs immediately.
	stopErr := errors.New("stop-reading")
	err = c.StreamLogs(ctx, mcID, virtax.StreamLogsOptions{}, func(_ *insidepb.Line) error {
		return stopErr
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("expected stopErr, got %v", err)
	}
}

type countingMachineClient struct {
	machinecontrolpb.MachineClient
	getCalls atomic.Int32
}

func (m *countingMachineClient) Get(ctx context.Context, in *machinecontrolpb.GetRequest, opts ...grpc.CallOption) (*clusterpb.Placed, error) {
	m.getCalls.Add(1)
	return m.MachineClient.Get(ctx, in, opts...)
}

func TestWaitForPhaseEventDrivenLowRPCCount(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	counter := &countingMachineClient{MachineClient: c.Machines}
	c.Machines = counter

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dk, err := c.Disks.FromImage(ctx, &diskpb.FromImageRequest{Image: "ghcr.io/example/event-wait:v1"})
	if err != nil {
		t.Fatalf("disk: %v", err)
	}
	mc, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}},
		},
	})
	if err != nil {
		t.Fatalf("create machine: %v", err)
	}

	// Trigger transition 180ms later; 15ms polling would issue ~12 Get calls,
	// whereas event-driven WaitForPhase should complete with <= 3 Get calls.
	errCh := make(chan error, 1)
	go func() {
		time.Sleep(180 * time.Millisecond)
		_, sErr := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()})
		errCh <- sErr
	}()

	start := time.Now()
	placed, err := c.WaitForPhase(ctx, mc.GetId(), machinepb.Phase_PHASE_RUNNING, 15*time.Millisecond)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("WaitForPhase failed: %v", err)
	}
	if sErr := <-errCh; sErr != nil {
		t.Fatalf("delayed Start failed: %v", sErr)
	}
	if placed.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("got phase %s, want RUNNING", placed.GetPhase())
	}
	if calls := counter.getCalls.Load(); calls > 3 {
		t.Fatalf("expected event-driven WaitForPhase to issue <= 3 Machines.Get RPCs, got %d (elapsed=%v)", calls, elapsed)
	}
	if elapsed > 280*time.Millisecond {
		t.Fatalf("expected prompt event wakeup before 300ms fallback poll, elapsed=%v", elapsed)
	}

	// Already in target phase -> instant 1 Get call.
	counter.getCalls.Store(0)
	if _, err := c.WaitForPhase(ctx, mc.GetId(), machinepb.Phase_PHASE_RUNNING, 15*time.Millisecond); err != nil {
		t.Fatalf("instant WaitForPhase failed: %v", err)
	}
	if calls := counter.getCalls.Load(); calls != 1 {
		t.Fatalf("expected 1 Get call when already in target phase, got %d", calls)
	}
}

func TestWaitForDiskReady(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dk, err := c.Disks.FromImage(ctx, &diskpb.FromImageRequest{Image: "docker.io/library/alpine:3.20"})
	if err != nil {
		t.Fatalf("FromImage: %v", err)
	}
	ready, err := c.WaitForDiskReady(ctx, dk.GetId(), 5*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitForDiskReady: %v", err)
	}
	if !ready.GetReady() {
		t.Fatalf("expected Ready=true, got false")
	}
}

func strPtr(s string) *string { return &s }
