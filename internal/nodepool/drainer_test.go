package nodepool

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func boolPtr(b bool) *bool { return &b }

func TestK8sNodeDrainerCordonEvictSkipDaemonSetAndMirrorAndUncordon(t *testing.T) {
	nodeName := "k3s-pool-1"
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nodeName,
			Labels: map[string]string{"virtax.dev/nodepool": "pool"},
		},
	}
	appPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: nodeName},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	dsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fluentd-abc",
			Namespace: "kube-system",
			OwnerReferences: []metav1.OwnerReference{
				{Kind: "DaemonSet", Name: "fluentd", Controller: boolPtr(true)},
			},
		},
		Spec:   corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	mirrorPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "static-proxy",
			Namespace:   "kube-system",
			Annotations: map[string]string{corev1.MirrorPodAnnotationKey: "hash-123"},
		},
		Spec:   corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	donePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-done", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: nodeName},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	otherNodePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "other-app", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: "k3s-pool-2"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kube := fake.NewClientset(node, appPod, dsPod, mirrorPod, donePod, otherNodePod)

	var mu sync.Mutex
	var evicted []string
	kube.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		createAction, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		ev, ok := createAction.GetObject().(*policyv1.Eviction)
		if !ok {
			return false, nil, nil
		}
		mu.Lock()
		evicted = append(evicted, ev.Namespace+"/"+ev.Name)
		mu.Unlock()
		// Simulate API server deleting the evicted pod asynchronously.
		go func(ns, name string) {
			time.Sleep(15 * time.Millisecond)
			_ = kube.CoreV1().Pods(ns).Delete(context.Background(), name, metav1.DeleteOptions{})
		}(ev.Namespace, ev.Name)
		return true, ev, nil
	})

	drainer := NewK8sNodeDrainer(kube, WithDrainPollInterval(5*time.Millisecond))
	if err := drainer.CordonAndDrain(context.Background(), nodeName, 2*time.Second); err != nil {
		t.Fatalf("CordonAndDrain failed: %v", err)
	}

	gotNode, err := kube.CoreV1().Nodes().Get(context.Background(), nodeName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !gotNode.Spec.Unschedulable {
		t.Fatalf("expected node %q to be cordoned (unschedulable=true)", nodeName)
	}
	mu.Lock()
	evCopy := append([]string(nil), evicted...)
	mu.Unlock()
	if len(evCopy) != 1 || evCopy[0] != "default/web-1" {
		t.Fatalf("expected only default/web-1 evicted, got %v", evCopy)
	}
	// DaemonSet, mirror, terminal, and other-node pods must remain intact.
	for _, keep := range [][2]string{
		{"kube-system", "fluentd-abc"},
		{"kube-system", "static-proxy"},
		{"default", "job-done"},
		{"default", "other-app"},
	} {
		if _, err := kube.CoreV1().Pods(keep[0]).Get(context.Background(), keep[1], metav1.GetOptions{}); err != nil {
			t.Fatalf("pod %s/%s should NOT have been evicted: %v", keep[0], keep[1], err)
		}
	}

	if err := drainer.Uncordon(context.Background(), nodeName); err != nil {
		t.Fatalf("Uncordon failed: %v", err)
	}
	gotNode, err = kube.CoreV1().Nodes().Get(context.Background(), nodeName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gotNode.Spec.Unschedulable {
		t.Fatalf("expected node %q to be uncordoned (unschedulable=false)", nodeName)
	}
}

func TestK8sNodeDrainerTimeoutAndPDBFailure(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w1"}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "stuck", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: "w1"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// Case 1: Eviction returns 429 TooManyRequests (PDB violation).
	kubePDB := fake.NewClientset(node.DeepCopy(), pod.DeepCopy())
	kubePDB.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "eviction" {
			return true, nil, apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget", 10)
		}
		return false, nil, nil
	})
	dPDB := NewK8sNodeDrainer(kubePDB, WithDrainPollInterval(5*time.Millisecond))
	if err := dPDB.CordonAndDrain(context.Background(), "w1", 500*time.Millisecond); err == nil {
		t.Fatal("expected PDB eviction failure to fail drain")
	}

	// Case 2: Eviction accepted but pod never disappears -> graceTimeout expires.
	kubeTimeout := fake.NewClientset(node.DeepCopy(), pod.DeepCopy())
	kubeTimeout.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "eviction" {
			return true, action.(k8stesting.CreateAction).GetObject(), nil
		}
		return false, nil, nil
	})
	dTimeout := NewK8sNodeDrainer(kubeTimeout, WithDrainPollInterval(5*time.Millisecond))
	if err := dTimeout.CordonAndDrain(context.Background(), "w1", 40*time.Millisecond); err == nil {
		t.Fatal("expected drain timeout when evicted pod never terminates")
	}
}

type recordingDrainer struct {
	mu      sync.Mutex
	events  []string
	failErr error
}

func (r *recordingDrainer) CordonAndDrain(_ context.Context, nodeName string, _ time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, "drain:"+nodeName)
	return r.failErr
}

func (r *recordingDrainer) Uncordon(_ context.Context, nodeName string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, "uncordon:"+nodeName)
	return nil
}

func TestAutoscalerDrainBeforeHibernateWakeUncordonAndAbortOnDrainFail(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	now := time.Unix(5000, 0)
	scaler := &fakeScaler{}
	scaler.SetPending(1)
	drainer := &recordingDrainer{}

	as, err := New(Config{
		Client:        client,
		Scaler:        scaler,
		Drainer:       drainer,
		DrainTimeout:  time.Second,
		PoolName:      "safe",
		MinWorkers:    0,
		MaxWorkers:    4,
		PodsPerWorker: 1,
		IdleTTL:       10 * time.Second,
		PollInterval:  5 * time.Millisecond,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Scale 0 -> 1.
	dec, err := as.Reconcile(context.Background())
	if err != nil || dec.Forked != 1 {
		t.Fatalf("scale-up failed: dec=%+v err=%v", dec, err)
	}
	workers := as.Workers()
	w := workers[0]

	// Drain failure MUST abort hibernation and leave VM running!
	scaler.SetPending(0)
	now = now.Add(20 * time.Second)
	drainer.failErr = errors.New("PDB blocked eviction")
	dec, err = as.Reconcile(context.Background())
	if err == nil {
		t.Fatal("expected Reconcile to fail when drain fails")
	}
	if dec.Hibernated != 0 || as.Stats().DrainFailures != 1 {
		t.Fatalf("expected Hibernated=0 DrainFailures=1, got dec=%+v stats=%+v", dec, as.Stats())
	}
	gotVM, err := client.Machines.Get(context.Background(), &machinecontrolpb.GetRequest{Machine: w.MachineID})
	if err != nil {
		t.Fatal(err)
	}
	if gotVM.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("expected VM to stay PHASE_RUNNING on drain failure, got %s", gotVM.GetPhase())
	}

	// Drain succeeds -> hibernate -> wake -> uncordon!
	drainer.failErr = nil
	dec, err = as.Reconcile(context.Background())
	if err != nil || dec.Hibernated != 1 || as.Stats().Drains != 1 {
		t.Fatalf("drain+hibernate failed: dec=%+v stats=%+v err=%v", dec, as.Stats(), err)
	}
	scaler.SetPending(1)
	now = now.Add(5 * time.Second)
	dec, err = as.Reconcile(context.Background())
	if err != nil || dec.Woken != 1 {
		t.Fatalf("wake+uncordon failed: dec=%+v err=%v", dec, err)
	}

	drainer.mu.Lock()
	ev := append([]string(nil), drainer.events...)
	drainer.mu.Unlock()
	if len(ev) != 3 || ev[0] != "drain:"+w.ID || ev[1] != "drain:"+w.ID || ev[2] != "uncordon:"+w.ID {
		t.Fatalf("unexpected drain/uncordon sequence: %v", ev)
	}

	// Scrape /metrics and /healthz and verify all 6 vx_nodepool_* metrics exist.
	rec := httptest.NewRecorder()
	as.HTTPHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", rec.Code)
	}
	bodyBytes, _ := io.ReadAll(rec.Body)
	body := string(bodyBytes)
	for _, metric := range []string{
		"vx_nodepool_workers_running",
		"vx_nodepool_workers_hibernated",
		"vx_nodepool_seed_captures_total",
		"vx_nodepool_flattens_total",
		"vx_nodepool_drains_total",
		"vx_nodepool_drain_failures_total",
	} {
		if !strings.Contains(body, metric) {
			t.Errorf("missing expected metric %q in /metrics output", metric)
		}
	}

	hRec := httptest.NewRecorder()
	as.HTTPHandler().ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hRec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d", hRec.Code)
	}
}

func TestAutoscalerK3STokenUsesWriteOnlyEnvSecret(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Reject half-configured or non-sto_* secret references.
	for _, tc := range []struct {
		store string
		key   string
	}{
		{"sto_prod", ""},
		{"", "k3s_token"},
		{"plain_store", "k3s_token"},
		{"sto_prod", "bad/key"},
		{"sto_prod", "../escape"},
	} {
		if _, err := New(Config{
			Client:           client,
			Scaler:           &fakeScaler{},
			TokenSecretStore: tc.store,
			TokenSecretKey:   tc.key,
		}); err == nil {
			t.Errorf("expected secret ref (%q, %q) to be rejected", tc.store, tc.key)
		}
	}

	scaler := &fakeScaler{}
	scaler.SetPending(1)
	as, err := New(Config{
		Client:           client,
		Scaler:           scaler,
		PoolName:         "sec",
		K3SURL:           "https://10.0.0.1:6443",
		TokenSecretStore: "sto_cluster_auth",
		TokenSecretKey:   "k3s_agent_token",
		PollInterval:     5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := as.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	w := as.Workers()[0]
	placed, err := client.Machines.Get(context.Background(), &machinecontrolpb.GetRequest{Machine: w.MachineID})
	if err != nil {
		t.Fatal(err)
	}
	env := placed.GetInside().GetEnvironment().GetEnv()
	if env["K3S_URL"].GetValue() != "https://10.0.0.1:6443" {
		t.Fatalf("unexpected K3S_URL env: %+v", env["K3S_URL"])
	}
	tokEnv := env["K3S_TOKEN"]
	if tokEnv == nil {
		t.Fatal("missing K3S_TOKEN env entry")
	}
	if _, isPlain := tokEnv.GetEnvValue().(*machinepb.EnvValue_Value); isPlain {
		t.Fatalf("K3S_TOKEN MUST NEVER be plaintext EnvValue_Value, got %+v", tokEnv)
	}
	secRef := tokEnv.GetSecret()
	if secRef == nil || secRef.GetStore() != "sto_cluster_auth" || secRef.GetName() != "k3s_agent_token" {
		t.Fatalf("K3S_TOKEN expected write-only EnvValue_Secret sto_cluster_auth/k3s_agent_token, got %+v", tokEnv)
	}
}

func TestKubeClusterScalerInformerCountsUnschedulablePendingAndReadyWorkers(t *testing.T) {
	pUnsched := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable},
			},
		},
	}
	pSchedPending := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable},
			},
		},
	}
	pWaitingImage := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p3", Namespace: "default"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	nReady := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"virtax.dev/nodepool": "gpu"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	nNotReady := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n2", Labels: map[string]string{"virtax.dev/nodepool": "gpu"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
		},
	}
	nOtherPool := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n3", Labels: map[string]string{"virtax.dev/nodepool": "cpu"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	kube := fake.NewClientset(pUnsched, pSchedPending, pWaitingImage, nReady, nNotReady, nOtherPool)
	scaler := NewKubeClusterScaler(kube, "gpu", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := scaler.Start(ctx); err != nil {
		t.Fatalf("informer Start failed: %v", err)
	}
	pending, err := scaler.PendingPods(ctx)
	if err != nil || pending != 1 {
		t.Fatalf("PendingPods = %d err=%v, want 1", pending, err)
	}
	ready, err := scaler.ReadyWorkers(ctx)
	if err != nil || ready != 1 {
		t.Fatalf("ReadyWorkers = %d err=%v, want 1", ready, err)
	}
}
