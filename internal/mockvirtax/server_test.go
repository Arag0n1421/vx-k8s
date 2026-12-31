package mockvirtax_test

import (
	"context"
	"sync"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	guestservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/guest_service"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	hostservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host_service"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	secretpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/secret"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCoWLayerDepthLimitAndBeforeCaptureTimeout(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithBeforeCaptureTimeout(30 * time.Millisecond),
	)
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	baseDisk, err := c.Disks.FromImage(ctx, &diskpb.FromImageRequest{Image: "alpine:3.21"})
	if err != nil {
		t.Fatalf("from image: %v", err)
	}
	curMachine, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Oci{
				Oci: &machinepb.FromOci{Disk: baseDisk.GetId()},
			},
		},
	})
	if err != nil {
		t.Fatalf("create base machine: %v", err)
	}
	if _, err := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: curMachine.GetId()}); err != nil {
		t.Fatalf("start base machine: %v", err)
	}

	// Build a chain of depth 1..8 (all allowed).
	for depth := 1; depth <= mockvirtax.DefaultMaxLayerDepth; depth++ {
		pt, err := c.Machines.Capture(ctx, &machinecontrolpb.CaptureRequest{Machine: curMachine.GetId()})
		if err != nil {
			t.Fatalf("capture depth %d failed: %v", depth, err)
		}
		gotDepth, ok := srv.PointDepth(pt.GetId())
		if !ok || gotDepth != depth {
			t.Fatalf("point %s depth: got (%d,%v), want (%d,true)", pt.GetId(), gotDepth, ok, depth)
		}
		cpDisk, err := c.Disks.Copy(ctx, &diskpb.CopyRequest{Disk: baseDisk.GetId()})
		if err != nil {
			t.Fatalf("copy disk depth %d: %v", depth, err)
		}
		curMachine, err = c.CreateFromPoint(ctx, virtax.CreateFromPointRequest{
			PointID: pt.GetId(),
			DiskID:  cpDisk.GetId(),
		})
		if err != nil {
			t.Fatalf("fork depth %d: %v", depth, err)
		}
	}

	// Depth 9 must be rejected with FailedPrecondition and ErrLayerDepthExceeded.
	_, err = c.Machines.Capture(ctx, &machinecontrolpb.CaptureRequest{Machine: curMachine.GetId()})
	if !virtax.IsPreconditionFailed(err) || !virtax.IsLayerDepthExceeded(err) {
		t.Fatalf("expected layer depth FailedPrecondition/ErrLayerDepthExceeded at depth 9, got %v", err)
	}

	// Frozen base disk must reject removal with FailedPrecondition (DiskFrozen).
	if _, remErr := c.Disks.Remove(ctx, &diskpb.RemoveRequest{Disk: baseDisk.GetId()}); !virtax.IsPreconditionFailed(remErr) {
		t.Fatalf("expected DiskFrozen FailedPrecondition removing frozen disk, got %v", remErr)
	}

	// Slow before-capture hook triggers DeadlineExceeded.
	srv.Faults.InjectBeforeCaptureTimeout(100 * time.Millisecond)
	_, err = c.Machines.Capture(ctx, &machinecontrolpb.CaptureRequest{Machine: curMachine.GetId()})
	if virtax.StatusCode(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded on before-capture timeout, got %v", err)
	}
}

func TestPinnedVsUnpinnedWakeLatency(t *testing.T) {
	t.Parallel()

	// Scale bare-metal timings by 0.25 so wake delta is crisp (~23ms vs ~45ms) yet fast.
	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.25)),
	)
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dk, err := c.Disks.FromImage(ctx, &diskpb.FromImageRequest{Image: "postgres:17"})
	if err != nil {
		t.Fatalf("disk: %v", err)
	}
	mc, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()}); err != nil {
		t.Fatalf("start: %v", err)
	}
	pt, err := c.Machines.Capture(ctx, &machinecontrolpb.CaptureRequest{Machine: mc.GetId()})
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	cpDisk, err := c.Disks.Copy(ctx, &diskpb.CopyRequest{Disk: dk.GetId()})
	if err != nil {
		t.Fatalf("copy disk: %v", err)
	}
	fork, err := c.CreateFromPoint(ctx, virtax.CreateFromPointRequest{PointID: pt.GetId(), DiskID: cpDisk.GetId()})
	if err != nil {
		t.Fatalf("fork: %v", err)
	}

	// Unpinned wake.
	if _, err := c.HibernateAndWait(ctx, fork.GetId(), 5*time.Millisecond); err != nil {
		t.Fatalf("hibernate 1: %v", err)
	}
	t0 := time.Now()
	if _, err := c.WakeAndWait(ctx, fork.GetId(), 5*time.Millisecond); err != nil {
		t.Fatalf("wake unpinned: %v", err)
	}
	unpinnedDur := time.Since(t0)

	// Pin point on the machine's worker and wake again.
	if _, err := c.Points.Pin(ctx, &pointpb.PinRequest{Point: pt.GetId(), On: []string{fork.GetOn()}}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if _, err := c.HibernateAndWait(ctx, fork.GetId(), 5*time.Millisecond); err != nil {
		t.Fatalf("hibernate 2: %v", err)
	}
	t1 := time.Now()
	if _, err := c.WakeAndWait(ctx, fork.GetId(), 5*time.Millisecond); err != nil {
		t.Fatalf("wake pinned: %v", err)
	}
	pinnedDur := time.Since(t1)

	if pinnedDur >= unpinnedDur {
		t.Fatalf("expected pinned wake (%s) faster than unpinned wake (%s)", pinnedDur, unpinnedDur)
	}
}

func TestHostWakesSecretsHostedAndRegistries(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	srv.RegisterHostService(&clusterpb.HostService{Name: "vx-proxy", At: "169.254.169.254"})
	srv.RegisterGuestService(&clusterpb.GuestService{
		Name:  "vx-agent",
		Hooks: []clusterpb.Hook{clusterpb.Hook_HOOK_BEFORE_CAPTURE, clusterpb.Hook_HOOK_AFTER_WAKE},
	})
	srv.SetGuestCallHandler(func(_ context.Context, mc *clusterpb.Placed, svc, method string, payload []byte) ([]byte, error) {
		return []byte(mc.GetId() + ":" + svc + "." + method + ":" + string(payload)), nil
	})

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Registries.
	hs, err := c.HostServices.Get(ctx, &hostservicepb.GetRequest{Service: "vx-proxy"})
	if err != nil || hs.GetAt() != "169.254.169.254" {
		t.Fatalf("HostService.Get: hs=%v err=%v", hs, err)
	}
	gsList, err := c.GuestServices.List(ctx, &guestservicepb.ListRequest{})
	if err != nil || len(gsList.GetGuestServices()) != 1 {
		t.Fatalf("GuestServices.List: list=%v err=%v", gsList, err)
	}

	// Write-only Secret store.
	store, err := c.Secrets.CreateStore(ctx, &secretpb.CreateStoreRequest{
		Secrets: map[string][]byte{"API_KEY": []byte("super-secret-value")},
	})
	if err != nil {
		t.Fatalf("CreateStore: %v", err)
	}
	seen, err := c.Secrets.Get(ctx, &secretpb.GetRequest{
		Secret: &machinepb.SecretRef{Store: store.GetId(), Name: "API_KEY"},
	})
	if err != nil || seen.GetName() != "API_KEY" {
		t.Fatalf("Secret.Get: seen=%v err=%v", seen, err)
	}
	if raw, ok := srv.GetSecretValueForTest(store.GetId(), "API_KEY"); !ok || string(raw) != "super-secret-value" {
		t.Fatalf("expected stored secret bytes for test helper, got (%q,%v)", raw, ok)
	}

	// Network + machine with IP for Hosted.WhoIs.
	nw, err := c.Networks.Create(ctx, &networkpb.CreateRequest{})
	if err != nil {
		t.Fatalf("network create: %v", err)
	}
	dk, err := c.Disks.Create(ctx, &diskpb.CreateRequest{Size: 1 << 30})
	if err != nil {
		t.Fatalf("disk create: %v", err)
	}
	mc, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}}},
		Devices: []*machinepb.Device{
			{Kind: &machinepb.Device_Net{Net: &machinepb.NetDevice{Name: "eth0", Network: nw.GetId()}}},
		},
	})
	if err != nil {
		t.Fatalf("machine create: %v", err)
	}
	var ip string
	for _, dev := range mc.GetShape().GetDevices() {
		if n := dev.GetNet(); n != nil {
			ip = n.GetAddress()
		}
	}
	if ip == "" {
		t.Fatalf("expected auto-assigned IPv4 address")
	}

	hosted := clusterpb.NewHostedClient(c.Conn())
	who, err := hosted.WhoIs(ctx, &clusterpb.WhoIsRequest{Address: ip})
	if err != nil || who.GetId() != mc.GetId() {
		t.Fatalf("Hosted.WhoIs: who=%v err=%v", who, err)
	}
	if _, err := hosted.WhoIs(ctx, &clusterpb.WhoIsRequest{Address: "10.255.255.254"}); status.Code(err) != codes.NotFound {
		t.Fatalf("Hosted.WhoIs unknown IP: got %v, want NotFound", err)
	}

	callStream, err := hosted.Call(ctx)
	if err != nil {
		t.Fatalf("Hosted.Call open: %v", err)
	}
	if err := callStream.Send(&clusterpb.HostedCallRequest{
		Request: &clusterpb.HostedCallRequest_Start{
			Start: &clusterpb.HostedCallStart{Machine: mc.GetId(), Service: "vx-agent", Method: "Ping"},
		},
	}); err != nil {
		t.Fatalf("Hosted.Call start: %v", err)
	}
	if err := callStream.Send(&clusterpb.HostedCallRequest{
		Request: &clusterpb.HostedCallRequest_Chunk{Chunk: &clusterpb.HostedChunk{Bytes: []byte("hi")}},
	}); err != nil {
		t.Fatalf("Hosted.Call chunk: %v", err)
	}
	_ = callStream.CloseSend()
	resp, err := callStream.Recv()
	if err != nil {
		t.Fatalf("Hosted.Call recv: %v", err)
	}
	wantResp := mc.GetId() + ":vx-agent.Ping:hi"
	if string(resp.GetBytes()) != wantResp {
		t.Fatalf("Hosted.Call response: got %q, want %q", resp.GetBytes(), wantResp)
	}

	// Host --wakes + SimulateWakeOnRequest.
	if _, err := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()}); err != nil {
		t.Fatalf("start: %v", err)
	}
	wakes := true
	host, err := c.Hosts.Create(ctx, &hostpb.CreateRequest{
		Hostname: "app.vx.local",
		To:       &clusterpb.HostTarget{Machine: mc.GetId(), Port: 8080},
		Wakes:    &wakes,
	})
	if err != nil {
		t.Fatalf("host create: %v", err)
	}
	if _, err := c.HibernateAndWait(ctx, mc.GetId(), 5*time.Millisecond); err != nil {
		t.Fatalf("hibernate: %v", err)
	}
	woken, err := srv.SimulateWakeOnRequest(ctx, host.GetHostname())
	if err != nil || woken.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("SimulateWakeOnRequest: woken=%v err=%v", woken, err)
	}
	if srv.WakeOnRequestCount() != 1 {
		t.Fatalf("expected WakeOnRequestCount=1, got %d", srv.WakeOnRequestCount())
	}

	// Exhaust both workers and assert ResourceExhausted placement failure.
	srv.Faults.SetWorkerCapacityExhausted("worker-1", true)
	srv.Faults.SetWorkerCapacityExhausted("worker-2", true)
	_, err = c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}}},
	})
	if !virtax.IsResourceExhausted(err) {
		t.Fatalf("expected ResourceExhausted when all workers exhausted, got %v", err)
	}
	srv.Faults.SetWorkerCapacityExhausted("worker-1", false)
	srv.Faults.SetWorkerCapacityExhausted("worker-2", false)

	// Verify Cluster/Nodes, Pool, Totals.
	nodes, err := c.Cluster.Nodes(ctx, &clustercontrolpb.NodesRequest{})
	if err != nil || len(nodes.GetMembers()) != 2 {
		t.Fatalf("Cluster.Nodes: nodes=%v err=%v", nodes, err)
	}
	pool, err := c.Cluster.Pool(ctx, &clustercontrolpb.PoolRequest{})
	if err != nil || len(pool.GetVolumes()) != 1 {
		t.Fatalf("Cluster.Pool: pool=%v err=%v", pool, err)
	}
	totals, err := c.Cluster.Totals(ctx, &clustercontrolpb.TotalsRequest{})
	if err != nil || totals.GetMachines() != 1 {
		t.Fatalf("Cluster.Totals: totals=%v err=%v", totals, err)
	}
}

func TestConcurrentLifecycleUnderRace(t *testing.T) {
	t.Parallel()

	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()

	c, err := srv.Client()
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dk, err := c.Disks.Create(ctx, &diskpb.CreateRequest{Size: 1 << 30})
			if err != nil {
				errs <- err
				return
			}
			mc, err := c.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
				Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{Disk: dk.GetId()}}},
			})
			if err != nil {
				errs <- err
				return
			}
			if _, err := c.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: mc.GetId()}); err != nil {
				errs <- err
				return
			}
			if _, err := c.CaptureAndPinPoint(ctx, virtax.CaptureAndPinRequest{MachineID: mc.GetId()}); err != nil {
				errs <- err
				return
			}
			if _, err := c.Machines.Remove(ctx, &machinecontrolpb.RemoveRequest{Machine: mc.GetId()}); err != nil {
				errs <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}
}
