package provider

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
)

func TestScaleChaos200Pods(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	goroutinesBefore := runtime.NumGoroutine()

	const (
		numTemplates        = 10
		replicasPerTemplate = 20
		totalPods           = numTemplates * replicasPerTemplate
	)

	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.01)),
	)
	client, err := srv.Client()
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}

	p, err := New(Config{
		Client:            client,
		Zone:              "scale-chaos",
		PollInterval:      2 * time.Millisecond,
		ReaperInterval:    25 * time.Millisecond,
		ReconcileInterval: 100 * time.Millisecond,
		EventWorkers:      8,
	})
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var bgWG sync.WaitGroup
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		p.RunReaper(ctx)
	}()
	p.NotifyPods(ctx, func(_ *corev1.Pod) {})

	// Background chaos: drop live Cluster/Events streams and inject transient
	// Unavailable bursts across control-plane RPCs.
	chaosStop := make(chan struct{})
	var chaosWG sync.WaitGroup
	chaosWG.Add(2)
	go func() {
		defer chaosWG.Done()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-chaosStop:
				return
			case <-ticker.C:
				srv.Faults.DropActiveEventsStreams()
			}
		}
	}()
	go func() {
		defer chaosWG.Done()
		methods := []string{
			"/virtax.control.machine.Machine/Create",
			"/virtax.control.machine.Machine/Get",
			"/virtax.control.machine.Machine/Move",
			"/virtax.control.machine.Machine/Remove",
			"/virtax.control.disk.Disk/Copy",
			"/virtax.control.disk.Disk/Remove",
			"/virtax.control.point.Point/Pin",
		}
		ticker := time.NewTicker(35 * time.Millisecond)
		defer ticker.Stop()
		tick := 0
		for {
			select {
			case <-chaosStop:
				return
			case <-ticker.C:
				m := methods[tick%len(methods)]
				tick++
				srv.Faults.InjectUnavailable(m, 1)
			}
		}
	}()

	podSpec := func(tpl, rep int) *corev1.Pod {
		ann := map[string]string{
			annotations.CheckpointOnReady: "true",
			annotations.HibernateAfter:    "30s",
		}
		if rep == 0 {
			ann[annotations.ExposeHost] = fmt.Sprintf("chaos-tpl-%02d.virtax.dev", tpl)
		}
		return newTestPod(
			"chaos",
			fmt.Sprintf("tpl-%02d-rep-%02d", tpl, rep),
			fmt.Sprintf("ghcr.io/demo/chaos-tpl-%02d:v1", tpl),
			ann,
		)
	}

	retryOp := func(name string, fn func() error) error {
		var lastErr error
		for attempt := 0; attempt < 25; attempt++ {
			if err := fn(); err == nil {
				return nil
			} else {
				lastErr = err
			}
			time.Sleep(time.Duration(5+attempt*2) * time.Millisecond)
		}
		return fmt.Errorf("%s failed after retries: %w", name, lastErr)
	}

	// Phase A: Blast 200 concurrent pods across 10 templates with simultaneous
	// mid-flight DeletePod cancellations on replicas 17 and 18 of every template.
	var (
		phaseAWg   sync.WaitGroup
		createErrs atomic.Int64
		cancelHits atomic.Int64
		firstErrMu sync.Mutex
		firstErr   error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		createErrs.Add(1)
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
	}

	for tpl := 0; tpl < numTemplates; tpl++ {
		for rep := 0; rep < replicasPerTemplate; rep++ {
			phaseAWg.Add(1)
			go func(tplIdx, repIdx int) {
				defer phaseAWg.Done()
				pod := podSpec(tplIdx, repIdx)

				// Fire random mid-flight DeletePod cancellation on replicas 17 and 18.
				if repIdx == 17 || repIdx == 18 {
					var delWG sync.WaitGroup
					delWG.Add(1)
					go func() {
						defer delWG.Done()
						time.Sleep(time.Duration(1+(tplIdx+repIdx)%7) * time.Millisecond)
						if err := p.DeletePod(ctx, pod); err == nil {
							cancelHits.Add(1)
						}
					}()
					_ = p.CreatePod(ctx, pod)
					delWG.Wait()
					// Ensure cleanly deleted before verifying zero zombies / recreating.
					_ = retryOp("cleanup-canceled-"+pod.Name, func() error {
						return p.DeletePod(ctx, pod)
					})
					return
				}

				if err := retryOp("create-"+pod.Name, func() error {
					return p.CreatePod(ctx, pod)
				}); err != nil {
					recordErr(err)
				}
			}(tpl, rep)
		}
	}
	phaseAWg.Wait()
	if firstErr != nil {
		close(chaosStop)
		chaosWG.Wait()
		cancel()
		p.Wait()
		bgWG.Wait()
		_ = client.Close()
		srv.Close()
		t.Fatalf("Phase A failed (%d errors), first: %v", createErrs.Load(), firstErr)
	}

	// Verify canceled pods left zero zombie entries in provider.
	for tpl := 0; tpl < numTemplates; tpl++ {
		for _, rep := range []int{17, 18} {
			name := fmt.Sprintf("tpl-%02d-rep-%02d", tpl, rep)
			if _, err := p.GetPod(ctx, "chaos", name); err == nil {
				t.Fatalf("zombie pod record %s remained after mid-flight DeletePod", name)
			}
		}
	}

	// Recreate the 20 canceled pods (all should hit the 10 warm Points!).
	var recreateWG sync.WaitGroup
	for tpl := 0; tpl < numTemplates; tpl++ {
		for _, rep := range []int{17, 18} {
			recreateWG.Add(1)
			go func(tplIdx, repIdx int) {
				defer recreateWG.Done()
				pod := podSpec(tplIdx, repIdx)
				if err := retryOp("recreate-"+pod.Name, func() error {
					return p.CreatePod(ctx, pod)
				}); err != nil {
					recordErr(err)
				}
			}(tpl, rep)
		}
	}
	recreateWG.Wait()
	if firstErr != nil {
		t.Fatalf("recreate failed: %v", firstErr)
	}

	// Check warm-Point capture count and boot modes across all 200 pods.
	var coldCount, cloneCount int
	for tpl := 0; tpl < numTemplates; tpl++ {
		for rep := 0; rep < replicasPerTemplate; rep++ {
			name := fmt.Sprintf("tpl-%02d-rep-%02d", tpl, rep)
			got, gErr := p.GetPod(ctx, "chaos", name)
			if gErr != nil {
				t.Fatalf("GetPod(%s): %v", name, gErr)
			}
			switch got.Labels[LabelBootMode] {
			case "cold":
				coldCount++
			case "point_clone":
				cloneCount++
			default:
				t.Fatalf("unexpected boot mode %q for %s", got.Labels[LabelBootMode], name)
			}
		}
	}

	stats := p.Cache().Stats()
	pts, err := client.Points.List(ctx, &pointpb.ListRequest{})
	if err != nil {
		t.Fatalf("Points.List: %v", err)
	}
	if stats.Captures != numTemplates {
		t.Fatalf("expected exactly %d cache captures across %d templates, got %d (stats=%+v)",
			numTemplates, numTemplates, stats.Captures, stats)
	}
	if len(pts.GetPoints()) != numTemplates {
		t.Fatalf("expected exactly %d Virtax Points on server, got %d (duplicate leader capture or leak!)",
			numTemplates, len(pts.GetPoints()))
	}
	// If a template's leader pod happened to be one of the canceled replicas
	// (17 or 18) and was later recreated from the cached warm Point, coldCount
	// can be < numTemplates and cloneCount > totalPods-numTemplates.
	if coldCount > numTemplates || cloneCount < totalPods-numTemplates {
		t.Fatalf("expected cold<=%d clone>=%d (>=95%% hit rate), got cold=%d clone=%d",
			numTemplates, totalPods-numTemplates, coldCount, cloneCount)
	}

	// Phase B: Concurrent live-move on replicas 2 & 3, and hibernate + wake-on-request
	// cycles on replica 0 of each template.
	var (
		phaseBWG sync.WaitGroup
		bErrMu   sync.Mutex
		bErr     error
	)
	recordBErr := func(err error) {
		if err == nil {
			return
		}
		bErrMu.Lock()
		if bErr == nil {
			bErr = err
		}
		bErrMu.Unlock()
	}

	for tpl := 0; tpl < numTemplates; tpl++ {
		for _, rep := range []int{2, 3} {
			phaseBWG.Add(1)
			go func(tplIdx, repIdx int) {
				defer phaseBWG.Done()
				pod := podSpec(tplIdx, repIdx)
				mv := pod.DeepCopy()
				mv.Annotations[annotations.LiveMove] = "worker-2"
				if err := retryOp("livemove-"+pod.Name, func() error {
					return p.UpdatePod(ctx, mv)
				}); err != nil {
					recordBErr(err)
				}
			}(tpl, rep)
		}
		phaseBWG.Add(1)
		go func(tplIdx int) {
			defer phaseBWG.Done()
			pod := podSpec(tplIdx, 0)
			got, gErr := p.GetPod(ctx, "chaos", pod.Name)
			if gErr != nil {
				recordBErr(gErr)
				return
			}
			mID := got.Labels[LabelMachineID]
			host := fmt.Sprintf("chaos-tpl-%02d.virtax.dev", tplIdx)
			if err := retryOp("hibernate-"+pod.Name, func() error {
				_, hErr := client.HibernateAndWait(ctx, mID, 2*time.Millisecond)
				return hErr
			}); err != nil {
				recordBErr(err)
				return
			}
			if err := retryOp("wake-"+pod.Name, func() error {
				mc, wErr := srv.SimulateWakeOnRequest(ctx, host)
				if wErr != nil {
					return wErr
				}
				if mc.GetPhase() != machinepb.Phase_PHASE_RUNNING {
					return fmt.Errorf("expected PHASE_RUNNING after wake, got %s", mc.GetPhase())
				}
				return nil
			}); err != nil {
				recordBErr(err)
			}
		}(tpl)
	}
	phaseBWG.Wait()
	if bErr != nil {
		t.Fatalf("Phase B live-move/hibernate/wake failed: %v", bErr)
	}

	// Stop background chaos injectors before final teardown & strict leak assertions.
	close(chaosStop)
	chaosWG.Wait()

	// Phase C: Delete all 200 pods concurrently and assert zero leaks.
	var delWG sync.WaitGroup
	var delErrMu sync.Mutex
	var delErr error
	for tpl := 0; tpl < numTemplates; tpl++ {
		for rep := 0; rep < replicasPerTemplate; rep++ {
			delWG.Add(1)
			go func(tplIdx, repIdx int) {
				defer delWG.Done()
				pod := podSpec(tplIdx, repIdx)
				if err := retryOp("delete-"+pod.Name, func() error {
					return p.DeletePod(ctx, pod)
				}); err != nil {
					delErrMu.Lock()
					if delErr == nil {
						delErr = err
					}
					delErrMu.Unlock()
				}
			}(tpl, rep)
		}
	}
	delWG.Wait()
	if delErr != nil {
		t.Fatalf("Phase C delete failed: %v", delErr)
	}

	// Assert 0 leftover provider maps/entries.
	p.mu.RLock()
	leftPods := len(p.pods)
	leftMap := len(p.machineToPod)
	leftInFlight := len(p.inFlightCreate)
	p.mu.RUnlock()
	if leftPods != 0 || leftMap != 0 || leftInFlight != 0 {
		t.Fatalf("provider state leak: pods=%d machineToPod=%d inFlight=%d", leftPods, leftMap, leftInFlight)
	}

	// Assert 0 leaked Virtax machines.
	mcs, err := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
	if err != nil {
		t.Fatalf("Machines.List: %v", err)
	}
	if len(mcs.GetMachines()) != 0 {
		t.Fatalf("leaked %d Virtax machines after deleting all 200 pods", len(mcs.GetMachines()))
	}

	// Assert 0 leaked unfrozen writable disks (only frozen disks backing the 10 Points remain).
	dks, err := client.Disks.List(ctx, &diskpb.ListRequest{})
	if err != nil {
		t.Fatalf("Disks.List: %v", err)
	}
	ptsAfter, err := client.Points.List(ctx, &pointpb.ListRequest{})
	if err != nil {
		t.Fatalf("Points.List after delete: %v", err)
	}
	if len(ptsAfter.GetPoints()) != numTemplates {
		t.Fatalf("expected %d pinned Points after delete, got %d", numTemplates, len(ptsAfter.GetPoints()))
	}
	ptDisks := make(map[string]struct{}, numTemplates)
	for _, pt := range ptsAfter.GetPoints() {
		for _, pd := range pt.GetDisks() {
			ptDisks[pd.GetDisk()] = struct{}{}
		}
	}
	for _, dk := range dks.GetDisks() {
		if _, backedByPt := ptDisks[dk.GetId()]; !backedByPt || !dk.GetFrozen() {
			t.Fatalf("leaked disk %s (frozen=%v, referencedByPoint=%v)", dk.GetId(), dk.GetFrozen(), backedByPt)
		}
	}

	t.Logf("200-pod chaos PASSED: captures=%d points=%d cold=%d clone=%d (%.1f%% hit rate) wakeCount=%d cancelHits=%d remainingFrozenPointDisks=%d",
		stats.Captures, len(ptsAfter.GetPoints()), coldCount, cloneCount,
		100.0*float64(cloneCount)/float64(totalPods), srv.WakeOnRequestCount(), cancelHits.Load(), len(dks.GetDisks()))

	// Shut down all background loops and verify 0 leaked goroutines.
	cancel()
	p.Wait()
	bgWG.Wait()
	_ = client.Close()
	srv.Close()

	deadline := time.Now().Add(3 * time.Second)
	var goroutinesAfter int
	for time.Now().Before(deadline) {
		runtime.GC()
		goroutinesAfter = runtime.NumGoroutine()
		if goroutinesAfter <= goroutinesBefore+2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	buf := make([]byte, 16*1024)
	n := runtime.Stack(buf, true)
	t.Fatalf("goroutine leak detected: before=%d after=%d\n%s", goroutinesBefore, goroutinesAfter, string(buf[:n]))
}
