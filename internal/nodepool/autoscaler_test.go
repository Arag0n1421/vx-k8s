package nodepool

import (
	"context"
	"sync"
	"testing"
	"time"

	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
)

type fakeScaler struct {
	mu      sync.Mutex
	pending int
	ready   int
}

func (f *fakeScaler) SetPending(n int) {
	f.mu.Lock()
	f.pending = n
	f.mu.Unlock()
}

func (f *fakeScaler) PendingPods(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pending, nil
}

func (f *fakeScaler) ReadyWorkers(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready, nil
}

func TestAutoscalerBurstForkHibernateWakeAndFlatten(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	now := time.Unix(3000, 0)
	scaler := &fakeScaler{}
	scaler.SetPending(4)

	as, err := New(Config{
		Client:        client,
		Scaler:        scaler,
		PoolName:      "burst",
		MinWorkers:    1,
		MaxWorkers:    6,
		PodsPerWorker: 1,
		MaxLayerDepth: 8,
		IdleTTL:       30 * time.Second,
		PollInterval:  5 * time.Millisecond,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Burst scale 0 -> 4 workers from 1 pinned warm Point.
	dec, err := as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("burst reconcile failed: %v", err)
	}
	if dec.Forked != 4 || dec.Woken != 0 || dec.RunningAfter != 4 || dec.SeedPointID == "" {
		t.Fatalf("unexpected burst decision: %+v", dec)
	}
	if as.Stats().SeedCaptures != 1 {
		t.Fatalf("expected 1 seed capture, got %d", as.Stats().SeedCaptures)
	}

	// Demand drops to 0 and IdleTTL elapses: hibernate 3 workers, keep MinWorkers=1.
	scaler.SetPending(0)
	now = now.Add(45 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("scale-down reconcile failed: %v", err)
	}
	if dec.Hibernated != 3 || dec.RunningAfter != 1 {
		t.Fatalf("expected 3 hibernated & 1 running, got %+v", dec)
	}

	// New burst of 4: MUST wake the 3 hibernated workers BEFORE forking 1 new clone.
	scaler.SetPending(4)
	now = now.Add(5 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("wake-before-fork reconcile failed: %v", err)
	}
	if dec.Woken != 3 || dec.Forked != 1 || dec.RunningAfter != 5 {
		t.Fatalf("expected Woken=3 Forked=1 RunningAfter=5, got %+v", dec)
	}

	// Force depth to limit and request 1 more worker: MUST flatten seed point.
	as.SimulatePointDepth(8)
	scaler.SetPending(1)
	oldPt := dec.SeedPointID
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("flatten reconcile failed: %v", err)
	}
	if !dec.Flattened || dec.SeedPointID == oldPt || dec.Forked != 1 {
		t.Fatalf("expected flattened new seed point, got %+v (old=%s)", dec, oldPt)
	}
	if as.Stats().Flattens != 1 {
		t.Fatalf("expected Flattens=1, got %d", as.Stats().Flattens)
	}
}

func TestAutoscalerCooldown25PendingCapAndMinWorkersFloorAndDeadWorkerPrune(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	now := time.Unix(4000, 0)
	scaler := &fakeScaler{}
	scaler.SetPending(0)

	as, err := New(Config{
		Client:        client,
		Scaler:        scaler,
		PoolName:      "cool",
		MinWorkers:    1,
		MaxWorkers:    10,
		PodsPerWorker: 1,
		IdleTTL:       30 * time.Second,
		ScaleCooldown: 20 * time.Second,
		PollInterval:  5 * time.Millisecond,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// With MinWorkers=1 and pending=0, cold startup MUST warm 1 worker.
	dec, err := as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("minWorkers warm reconcile failed: %v", err)
	}
	if dec.Forked != 1 || dec.RunningAfter != 1 {
		t.Fatalf("expected MinWorkers=1 startup warm worker, got %+v", dec)
	}

	// 25 pending pods during cooldown: suppressed while lastScaleAt is recent.
	scaler.SetPending(25)
	now = now.Add(5 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("cooldown reconcile failed: %v", err)
	}
	if dec.Forked != 0 || dec.Woken != 0 || dec.RunningAfter != 1 {
		t.Fatalf("expected cooldown to suppress scaling, got %+v", dec)
	}

	// After cooldown elapses: capped strictly at MaxWorkers=10 (forks 9 more).
	now = now.Add(20 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("post-cooldown burst failed: %v", err)
	}
	if dec.Forked != 9 || dec.RunningAfter != 10 {
		t.Fatalf("expected Forked=9 RunningAfter=10 cap, got %+v", dec)
	}

	// Hibernate 9 idle workers, externally delete one hibernated VM, then demand 3:
	// autoscaler must prune the missing worker instead of wedging forever!
	scaler.SetPending(0)
	now = now.Add(40 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil || dec.Hibernated != 9 || dec.RunningAfter != 1 {
		t.Fatalf("hibernate 9 failed: dec=%+v err=%v", dec, err)
	}
	var deadID string
	for _, w := range as.Workers() {
		if w.State == StateHibernated {
			deadID = w.MachineID
			break
		}
	}
	if _, err := client.Machines.Remove(context.Background(), &machinecontrolpb.RemoveRequest{Machine: deadID}); err != nil {
		t.Fatal(err)
	}
	scaler.SetPending(9)
	now = now.Add(30 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile after external worker removal failed: %v", err)
	}
	if dec.Woken != 8 || dec.Forked != 1 || dec.RunningAfter != 10 {
		t.Fatalf("expected Woken=8 Forked=1 RunningAfter=10 after pruning dead worker, got %+v", dec)
	}
}
