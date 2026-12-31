package provider

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type testAttachIO struct {
	stdin  bytes.Buffer
	stdout nopWriteCloser
	stderr nopWriteCloser
}

type nopWriteCloser struct{ bytes.Buffer }

func (n *nopWriteCloser) Close() error { return nil }

func (t *testAttachIO) Stdin() io.Reader            { return &t.stdin }
func (t *testAttachIO) Stdout() io.WriteCloser      { return &t.stdout }
func (t *testAttachIO) Stderr() io.WriteCloser      { return &t.stderr }
func (t *testAttachIO) TTY() bool                   { return false }
func (t *testAttachIO) Resize() <-chan api.TermSize { return nil }

func newTestPod(ns, name, image string, ann map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   ns,
			Name:        name,
			Annotations: ann,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: image,
					Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
				},
			},
		},
	}
}

func TestProviderSingleFlightBurst20Replicas(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:       client,
		Zone:         "eu-central-1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	const replicas = 20
	var wg sync.WaitGroup
	errs := make([]error, replicas)
	for i := 0; i < replicas; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			pod := newTestPod("default", fmt.Sprintf("web-%d", idx), "ghcr.io/demo/web:v1", map[string]string{
				annotations.CheckpointOnReady: "true",
			})
			errs[idx] = p.CreatePod(context.Background(), pod)
		}(i)
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("replica %d CreatePod failed: %v", i, e)
		}
	}

	stats := p.Cache().Stats()
	if stats.Captures != 1 {
		t.Fatalf("expected exactly 1 single-flight capture across %d replicas, got %d", replicas, stats.Captures)
	}

	pods, err := p.GetPods(context.Background())
	if err != nil || len(pods) != replicas {
		t.Fatalf("GetPods() len=%d err=%v, want %d", len(pods), err, replicas)
	}
	coldCount, cloneCount := 0, 0
	for _, pod := range pods {
		switch pod.Labels[LabelBootMode] {
		case "cold":
			coldCount++
		case "point_clone":
			cloneCount++
		}
	}
	if coldCount != 1 || cloneCount != replicas-1 {
		t.Fatalf("cold=%d clone=%d, want cold=1 clone=%d", coldCount, cloneCount, replicas-1)
	}
}

func TestProviderLiveMoveHibernateWakeLogsExecAndDelete(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.05)))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	srv.SetExecHandler(func(_ context.Context, mc *clusterpb.Placed, start *insidepb.ExecStart, stdin []byte) ([]byte, []byte, int32, error) {
		return []byte("pong:" + mc.GetId()), nil, 0, nil
	})

	p, err := New(Config{
		Client:            client,
		Zone:              "lab-1",
		PollInterval:      5 * time.Millisecond,
		ReaperInterval:    20 * time.Millisecond,
		ReconcileInterval: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		p.Wait()
	}()

	var notifyMu sync.Mutex
	var events []*corev1.Pod
	p.NotifyPods(ctx, func(pod *corev1.Pod) {
		notifyMu.Lock()
		events = append(events, pod)
		notifyMu.Unlock()
	})

	pod := newTestPod("prod", "api-0", "ghcr.io/demo/api:v1", map[string]string{
		annotations.ExposeHost:     "api.prod.virtax.dev",
		annotations.HibernateAfter: "5s",
	})
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod failed: %v", err)
	}

	got, err := p.GetPod(ctx, "prod", "api-0")
	if err != nil {
		t.Fatal(err)
	}
	mID := got.Labels[LabelMachineID]
	srv.AppendMachineLog(mID, insidepb.Line_STREAM_OUTPUT, "server listening on :8080")

	// Logs.
	rc, err := p.GetContainerLogs(ctx, "prod", "api-0", "app", api.ContainerLogOpts{Tail: 5})
	if err != nil {
		t.Fatalf("GetContainerLogs failed: %v", err)
	}
	logBytes, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !strings.Contains(string(logBytes), "server listening on :8080") {
		t.Fatalf("unexpected logs: %q", string(logBytes))
	}

	// Exec.
	attach := &testAttachIO{}
	if err := p.RunInContainer(ctx, "prod", "api-0", "app", []string{"ping"}, attach); err != nil {
		t.Fatalf("RunInContainer failed: %v", err)
	}
	if gotOut := attach.stdout.String(); gotOut != "pong:"+mID {
		t.Fatalf("exec stdout = %q, want pong:%s", gotOut, mID)
	}

	// Live-move to the other worker node.
	target := "worker-2"
	if got.Labels[LabelWorkerNode] == "worker-2" {
		target = "worker-1"
	}
	pod.Annotations[annotations.LiveMove] = target
	if err := p.UpdatePod(ctx, pod); err != nil {
		t.Fatalf("UpdatePod live-move failed: %v", err)
	}
	moved, _ := p.GetPod(ctx, "prod", "api-0")
	if moved.Labels[LabelWorkerNode] != target {
		t.Fatalf("expected worker node %s after live-move, got %s", target, moved.Labels[LabelWorkerNode])
	}
	if moved.Annotations[annotations.LastMovePauseMs] == "" {
		t.Fatal("expected virtax.dev/last-move-pause-ms annotation to be populated")
	}

	// Hibernate directly and verify event-driven NotifyPods updates PodCondition.
	if _, err := client.HibernateAndWait(ctx, mID, 5*time.Millisecond); err != nil {
		t.Fatalf("HibernateAndWait failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var hibCond corev1.ConditionStatus
	for time.Now().Before(deadline) {
		st, _ := p.GetPodStatus(ctx, "prod", "api-0")
		for _, c := range st.Conditions {
			if c.Type == ConditionHibernated {
				hibCond = c.Status
			}
		}
		if hibCond == corev1.ConditionTrue {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if hibCond != corev1.ConditionTrue {
		t.Fatalf("expected VirtaxHibernated=True via Cluster.Events, got %s", hibCond)
	}

	// Wake-on-request via exposed Host with wakes=true.
	if _, err := srv.SimulateWakeOnRequest(ctx, "api.prod.virtax.dev"); err != nil {
		t.Fatalf("SimulateWakeOnRequest failed: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := p.GetPodStatus(ctx, "prod", "api-0")
		for _, c := range st.Conditions {
			if c.Type == ConditionHibernated && c.Status == corev1.ConditionFalse {
				hibCond = corev1.ConditionFalse
			}
		}
		if hibCond == corev1.ConditionFalse {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if hibCond != corev1.ConditionFalse {
		t.Fatalf("expected VirtaxHibernated=False after wake, got %s", hibCond)
	}

	// Metrics / healthz / readyz HTTP endpoints.
	addr, _, err := p.StartMetricsServer(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartMetricsServer failed: %v", err)
	}
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "vx_k8s_pod_boot_seconds") || !strings.Contains(string(body), "vx_k8s_live_move_pause_seconds") {
		t.Fatalf("metrics response missing expected series (status %d)", resp.StatusCode)
	}

	// Node capacity derived from Virtax workers.
	nodeObj := &corev1.Node{}
	if err := p.ConfigureNode(ctx, nodeObj); err != nil {
		t.Fatalf("ConfigureNode failed: %v", err)
	}
	if nodeObj.Status.Capacity.Cpu().Value() != 128 {
		t.Fatalf("expected 128 total CPUs (2x64), got %d", nodeObj.Status.Capacity.Cpu().Value())
	}

	// Idempotent delete.
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod failed: %v", err)
	}
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatalf("second DeletePod should be idempotent, got: %v", err)
	}
	if _, err := p.GetPod(ctx, "prod", "api-0"); !errdefs.IsNotFound(err) {
		t.Fatalf("expected NotFound after DeletePod, got %v", err)
	}
}

func TestProviderForkFromAutoFlattensAtMaxLayerDepth(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant),
		mockvirtax.WithMaxLayerDepth(2),
	)
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:        client,
		Zone:          "cow-test",
		MaxLayerDepth: 2,
		PollInterval:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	prev := "seed"
	if err := p.CreatePod(ctx, newTestPod("default", prev, "ghcr.io/demo/chain:v1", map[string]string{
		annotations.MaxLayerDepth: "2",
	})); err != nil {
		t.Fatal(err)
	}

	// Chain 4 forks past maxLayerDepth=2; automatic flattening must keep every fork succeeding.
	for i := 1; i <= 4; i++ {
		name := fmt.Sprintf("fork-%d", i)
		err := p.CreatePod(ctx, newTestPod("default", name, "ghcr.io/demo/chain:v1", map[string]string{
			annotations.ForkFrom:      "default/" + prev,
			annotations.MaxLayerDepth: "2",
		}))
		if err != nil {
			t.Fatalf("fork %d from %s failed: %v", i, prev, err)
		}
		prev = name
	}

	if st := p.Cache().Stats(); st.Flattens < 1 {
		t.Fatalf("expected automatic CoW flatten to fire at least once, got %d", st.Flattens)
	}
}
