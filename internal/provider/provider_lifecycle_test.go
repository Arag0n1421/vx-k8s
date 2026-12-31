package provider

import (
	"context"
	"strings"
	"testing"
	"time"

	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestInitContainersSuccessAndFailure(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:       client,
		Zone:         "init-test",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Case 1: Init container exits 0 -> main container boots cleanly.
	podOK := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "init-ok"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "migrate", Image: "ghcr.io/demo/migrate:v1"}},
			Containers:     []corev1.Container{{Name: "app", Image: "ghcr.io/demo/app:v1"}},
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- p.CreatePod(ctx, podOK)
	}()

	// Wait for the init VM to appear and exit it with code 0.
	var initID string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		list, _ := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
		for _, m := range list.GetMachines() {
			if strings.Contains(m.GetName(), "init-ok-init-migrate") && m.GetPhase() == machinepb.Phase_PHASE_RUNNING {
				initID = m.GetId()
				break
			}
		}
		if initID != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if initID == "" {
		t.Fatal("init container VM never appeared")
	}
	if err := srv.SimulateMachineExit(initID, 0, ""); err != nil {
		t.Fatalf("simulate init exit 0: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("CreatePod with succeeding init container failed: %v", err)
	}
	st, err := p.GetPodStatus(ctx, "default", "init-ok")
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != corev1.PodRunning || len(st.InitContainerStatuses) != 1 || st.InitContainerStatuses[0].State.Terminated.ExitCode != 0 {
		t.Fatalf("unexpected pod status after init success: %+v", st)
	}

	// Case 2: Init container exits 42 -> pod marked PodFailed with exact exit code.
	podFail := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "init-fail"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "check", Image: "ghcr.io/demo/check:v1"}},
			Containers:     []corev1.Container{{Name: "app", Image: "ghcr.io/demo/app:v1"}},
		},
	}
	doneFail := make(chan error, 1)
	go func() {
		doneFail <- p.CreatePod(ctx, podFail)
	}()

	initFailID := ""
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		list, _ := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
		for _, m := range list.GetMachines() {
			if strings.Contains(m.GetName(), "init-fail-init-check") && m.GetPhase() == machinepb.Phase_PHASE_RUNNING {
				initFailID = m.GetId()
				break
			}
		}
		if initFailID != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if initFailID == "" {
		t.Fatal("failing init container VM never appeared")
	}
	if err := srv.SimulateMachineExit(initFailID, 42, ""); err != nil {
		t.Fatalf("simulate init exit 42: %v", err)
	}
	if err := <-doneFail; err == nil {
		t.Fatal("expected CreatePod error when init container exited 42")
	}
	stFail, err := p.GetPodStatus(ctx, "default", "init-fail")
	if err != nil {
		t.Fatalf("expected failed init pod status to be retained, got %v", err)
	}
	if stFail.Phase != corev1.PodFailed || stFail.InitContainerStatuses[0].State.Terminated.ExitCode != 42 {
		t.Fatalf("unexpected failed init status: %+v", stFail)
	}
}

func TestRestartPolicyAndExitCodesAndSignals(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:            client,
		Zone:              "exit-test",
		PollInterval:      5 * time.Millisecond,
		ReconcileInterval: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		p.Wait()
	}()
	p.NotifyPods(ctx, func(_ *corev1.Pod) {})

	cases := []struct {
		name      string
		policy    corev1.RestartPolicy
		wantWhen  machinepb.WhenItEnds
		exitCode  int32
		signal    string
		wantPhase corev1.PodPhase
		wantCode  int32
	}{
		{"always-zero", corev1.RestartPolicyAlways, machinepb.WhenItEnds_WHEN_IT_ENDS_RESTART, 0, "", corev1.PodSucceeded, 0},
		{"onfail-nonzero", corev1.RestartPolicyOnFailure, machinepb.WhenItEnds_WHEN_IT_ENDS_RESTART_ON_FAILURE, 13, "", corev1.PodFailed, 13},
		{"never-sigkill", corev1.RestartPolicyNever, machinepb.WhenItEnds_WHEN_IT_ENDS_STOP, 0, "SIGKILL", corev1.PodFailed, 137},
	}

	for _, tc := range cases {
		pod := newTestPod("default", tc.name, "ghcr.io/demo/job:v1", nil)
		pod.Spec.RestartPolicy = tc.policy
		if err := p.CreatePod(ctx, pod); err != nil {
			t.Fatalf("%s CreatePod: %v", tc.name, err)
		}
		got, _ := p.GetPod(ctx, "default", tc.name)
		mID := got.Labels[LabelMachineID]
		mc, err := client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: mID})
		if err != nil {
			t.Fatalf("%s Machines.Get: %v", tc.name, err)
		}
		if mc.GetInside().GetRun().GetWhenItEnds() != tc.wantWhen {
			t.Fatalf("%s WhenItEnds = %v, want %v", tc.name, mc.GetInside().GetRun().GetWhenItEnds(), tc.wantWhen)
		}

		if err := srv.SimulateMachineExit(mID, tc.exitCode, tc.signal); err != nil {
			t.Fatalf("%s SimulateMachineExit: %v", tc.name, err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			st, _ := p.GetPodStatus(ctx, "default", tc.name)
			if st != nil && st.Phase == tc.wantPhase {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		st, _ := p.GetPodStatus(ctx, "default", tc.name)
		if st.Phase != tc.wantPhase || st.ContainerStatuses[0].State.Terminated == nil || st.ContainerStatuses[0].State.Terminated.ExitCode != tc.wantCode {
			t.Fatalf("%s status = phase=%s term=%+v, want phase=%s code=%d", tc.name, st.Phase, st.ContainerStatuses[0].State.Terminated, tc.wantPhase, tc.wantCode)
		}
	}
}

func TestDeletePodCancelsInFlightCreate(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.15)),
	)
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:       client,
		Zone:         "cancel-create",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	pod := newTestPod("default", "racy", "ghcr.io/demo/slow:v1", map[string]string{
		annotations.HibernateAfter: "10s",
	})
	createDone := make(chan error, 1)
	go func() {
		createDone <- p.CreatePod(ctx, pod)
	}()

	time.Sleep(25 * time.Millisecond)
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod during CreatePod failed: %v", err)
	}
	if err := <-createDone; err != nil {
		t.Fatalf("CreatePod returned unexpected error after cancel: %v", err)
	}

	pods, _ := p.GetPods(ctx)
	if len(pods) != 0 {
		t.Fatalf("expected 0 pods (no zombie resurrection), got %d", len(pods))
	}
	if p.Reaper().TrackedCount() != 0 {
		t.Fatalf("expected 0 reaper entries, got %d", p.Reaper().TrackedCount())
	}
	list, _ := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
	if len(list.GetMachines()) != 0 {
		t.Fatalf("expected 0 leaked Virtax machines, got %d", len(list.GetMachines()))
	}
}

func TestDeletePodRetainsRecordOnTransientRemoveError(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{Client: client, Zone: "del-retry", PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	pod := newTestPod("default", "sticky", "ghcr.io/demo/sticky:v1", nil)
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}

	srv.Faults.InjectUnavailable("/virtax.control.machine.Machine/Remove", 1)
	if err := p.DeletePod(ctx, pod); err == nil {
		t.Fatal("expected first DeletePod to fail on transient Unavailable")
	}

	// Retry must still see the tracked record and remove the backing machine.
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatalf("second DeletePod retry failed: %v", err)
	}
	list, _ := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
	if len(list.GetMachines()) != 0 {
		t.Fatalf("expected 0 Virtax machines after DeletePod retry, got %d", len(list.GetMachines()))
	}
}

func TestResyncAfterProviderRestartAndCalledOffAndExternalRemove(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	p1, err := New(Config{Client: client, Zone: "resync", PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	pRun := newTestPod("ns1", "alive", "ghcr.io/demo/alive:v1", nil)
	pCrash := newTestPod("ns2", "crashed", "ghcr.io/demo/crash:v1", nil)
	if err := p1.CreatePod(ctx, pRun); err != nil {
		t.Fatal(err)
	}
	if err := p1.CreatePod(ctx, pCrash); err != nil {
		t.Fatal(err)
	}
	crashRec, _ := p1.GetPod(ctx, "ns2", "crashed")
	if err := srv.SimulateMachineExit(crashRec.Labels[LabelMachineID], 7, ""); err != nil {
		t.Fatal(err)
	}

	// Simulate vx-kubelet restart with a fresh empty Provider.
	p2, err := New(Config{
		Client:            client,
		Zone:              "resync",
		PollInterval:      5 * time.Millisecond,
		ReconcileInterval: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	restored, err := p2.Resync(ctx)
	if err != nil || restored != 2 {
		t.Fatalf("Resync() = (%d, %v), want (2, nil)", restored, err)
	}
	stAlive, err := p2.GetPodStatus(ctx, "ns1", "alive")
	if err != nil || stAlive.Phase != corev1.PodRunning {
		t.Fatalf("resynced alive status = %+v err=%v", stAlive, err)
	}
	stCrash, err := p2.GetPodStatus(ctx, "ns2", "crashed")
	if err != nil || stCrash.Phase != corev1.PodFailed || stCrash.ContainerStatuses[0].State.Terminated.ExitCode != 7 {
		t.Fatalf("resynced crashed status = %+v err=%v", stCrash, err)
	}

	// Verify MachineCalledOff event surfaces on pod annotations and external remove cleans up.
	aliveRec, _ := p2.GetPod(ctx, "ns1", "alive")
	mID := aliveRec.Labels[LabelMachineID]
	p2.applyMachineEvent(ctx, mID, &clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachineCalledOff{
			MachineCalledOff: &clustercontrolpb.MachineCalledOff{
				Machine: mID,
				Doing:   clustercontrolpb.MachineCalledOff_DOING_MOVE,
				Why:     "dirty rate too high",
			},
		},
	})
	gotAfter, _ := p2.GetPod(ctx, "ns1", "alive")
	if !strings.Contains(gotAfter.Annotations[annotations.Prefix+"last-called-off"], "dirty rate too high") {
		t.Fatalf("expected last-called-off annotation, got %v", gotAfter.Annotations)
	}

	p2.reaper.Track(podKey("ns1", "alive"), mID, 10*time.Second)
	p2.applyMachineEvent(ctx, mID, &clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachineRemoved{
			MachineRemoved: &clustercontrolpb.MachineRemoved{Machine: mID},
		},
	})
	if p2.Reaper().TrackedCount() != 0 {
		t.Fatalf("expected external MachineRemoved to untrack reaper, got %d", p2.Reaper().TrackedCount())
	}
}

func TestProviderForkChain15ConsecutiveNoDepthError(t *testing.T) {
	// Enforce Virtax's verified default CoW chain limit of 8 while chaining 15
	// consecutive forks: auto-flattening must prevent ErrLayerDepthExceeded.
	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant),
		mockvirtax.WithMaxLayerDepth(8),
	)
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:        client,
		Zone:          "cow-15",
		MaxLayerDepth: 8,
		PollInterval:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	prev := "seed-0"
	if err := p.CreatePod(ctx, newTestPod("default", prev, "ghcr.io/demo/chain15:v1", map[string]string{
		annotations.MaxLayerDepth: "8",
	})); err != nil {
		t.Fatalf("seed CreatePod failed: %v", err)
	}

	for i := 1; i <= 15; i++ {
		name := "fork-" + string(rune('a'+i-1))
		err := p.CreatePod(ctx, newTestPod("default", name, "ghcr.io/demo/chain15:v1", map[string]string{
			annotations.ForkFrom:      "default/" + prev,
			annotations.MaxLayerDepth: "8",
		}))
		if err != nil {
			t.Fatalf("fork %d (%s from %s) failed: %v", i, name, prev, err)
		}
		prev = name
	}

	if st := p.Cache().Stats(); st.Flattens < 1 {
		t.Fatalf("expected at least 1 automatic flatten across 15 consecutive forks with maxLayerDepth=8, got %d", st.Flattens)
	}
}

func TestLiveMoveWakesHibernatedPodAndRecoversMidWayFailure(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{Client: client, Zone: "hib-move", PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	pod := newTestPod("default", "sleeper", "ghcr.io/demo/sleeper:v1", map[string]string{
		annotations.HibernateAfter: "30s",
	})
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	created, _ := p.GetPod(ctx, "default", "sleeper")
	mID := created.Labels[LabelMachineID]
	origNode := created.Labels[LabelWorkerNode]
	targetNode := "worker-2"
	if origNode == "worker-2" {
		targetNode = "worker-1"
	}

	// Hibernate externally (simulating race where local flag is still false).
	if _, err := client.HibernateAndWait(ctx, mID, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	// RunInContainer must wake even when local rec.hibernated is stale false!
	attach := &testAttachIO{}
	if err := p.RunInContainer(ctx, "default", "sleeper", "app", []string{"true"}, attach); err != nil {
		t.Fatalf("RunInContainer on hibernated pod with stale local flag failed: %v", err)
	}

	// Hibernate again, then live-move to targetNode: must auto-wake and succeed!
	if _, err := client.HibernateAndWait(ctx, mID, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	p.markPodHibernated(podKey("default", "sleeper"), true)

	// Inject failure on non-existent target first: must NOT update workerNode or lastMoveTarget.
	badPod := pod.DeepCopy()
	badPod.Annotations[annotations.LiveMove] = "worker-nonexistent"
	if err := p.UpdatePod(ctx, badPod); err == nil {
		t.Fatal("expected live-move to nonexistent worker to fail")
	}
	afterFail, _ := p.GetPod(ctx, "default", "sleeper")
	if afterFail.Labels[LabelWorkerNode] != origNode {
		t.Fatalf("mid-way failed move corrupted workerNode: got %s want %s", afterFail.Labels[LabelWorkerNode], origNode)
	}

	// Subsequent UpdatePod to real targetNode must succeed!
	goodPod := pod.DeepCopy()
	goodPod.Annotations[annotations.LiveMove] = targetNode
	if err := p.UpdatePod(ctx, goodPod); err != nil {
		t.Fatalf("retry live-move to %s failed: %v", targetNode, err)
	}
	afterMove, _ := p.GetPod(ctx, "default", "sleeper")
	if afterMove.Labels[LabelWorkerNode] != targetNode {
		t.Fatalf("expected workerNode=%s, got %s", targetNode, afterMove.Labels[LabelWorkerNode])
	}
}
