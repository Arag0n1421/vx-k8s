package provider

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestReadinessProbeFailureBlocksPointCapture(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, start *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		if len(start.GetExec().GetCommand()) > 0 && start.GetExec().GetCommand()[0] == "/ready" {
			return nil, []byte("not ready yet"), 1, nil
		}
		return []byte("ok"), nil, 0, nil
	})

	p, err := New(Config{
		Client:       client,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "unready-leader",
			Annotations: map[string]string{annotations.CheckpointOnReady: "true"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "ghcr.io/demo/unready:v1",
					ReadinessProbe: &corev1.Probe{
						ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/ready"}}},
						PeriodSeconds:    1,
						FailureThreshold: 2,
						TimeoutSeconds:   1,
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.CreatePod(ctx, pod); err == nil {
		t.Fatal("expected CreatePod to fail when checkpoint-on-ready leader fails ReadinessProbe")
	}

	pts, err := client.Points.List(ctx, &pointpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pts.GetPoints()) != 0 {
		t.Fatalf("expected 0 captured points on readiness failure, got %d", len(pts.GetPoints()))
	}
	mcs, err := client.Machines.List(ctx, &machinecontrolpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(mcs.GetMachines()) != 0 {
		t.Fatalf("expected failed leader machine cleaned up, got %d", len(mcs.GetMachines()))
	}
	dks, err := client.Disks.List(ctx, &diskpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(dks.GetDisks()) != 0 {
		t.Fatalf("expected failed leader disk cleaned up, got %d", len(dks.GetDisks()))
	}
}

func TestLivenessProbeRestartsIncrementsCountAndPausesOnHibernate(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var (
		failProbe  atomic.Bool
		probeCalls atomic.Int32
	)
	failProbe.Store(true)
	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, start *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		if len(start.GetExec().GetCommand()) > 0 && start.GetExec().GetCommand()[0] == "/live" {
			probeCalls.Add(1)
			if failProbe.Load() {
				return nil, []byte("wedged"), 1, nil
			}
			return []byte("healthy"), nil, 0, nil
		}
		return []byte("ok"), nil, 0, nil
	})

	p, err := New(Config{
		Client:            client,
		PollInterval:      5 * time.Millisecond,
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

	var (
		mu       sync.Mutex
		sawUnrd  bool
		sawReset bool
	)
	p.NotifyPods(ctx, func(pod *corev1.Pod) {
		mu.Lock()
		defer mu.Unlock()
		if len(pod.Status.ContainerStatuses) == 0 {
			return
		}
		cs := pod.Status.ContainerStatuses[0]
		if cs.RestartCount >= 1 && !cs.Ready {
			sawUnrd = true
			// Stop failing once we observe the restart transition so recovery passes.
			failProbe.Store(false)
		}
		if cs.RestartCount >= 1 && cs.Ready {
			sawReset = true
		}
	})

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "liveness-app"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "ghcr.io/demo/live:v1",
					LivenessProbe: &corev1.Probe{
						ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/live"}}},
						PeriodSeconds:    1,
						FailureThreshold: 2,
						TimeoutSeconds:   1,
					},
				},
			},
		},
	}
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := sawUnrd && sawReset
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	if !sawUnrd || !sawReset {
		mu.Unlock()
		t.Fatalf("expected liveness failure -> Ready=False+RestartCount=1 -> recovery Ready=True, got sawUnrd=%v sawReset=%v", sawUnrd, sawReset)
	}
	mu.Unlock()

	got, _ := p.GetPod(ctx, "default", "liveness-app")
	mID := got.Labels[LabelMachineID]

	// Hibernate: liveness probe must stop firing.
	if _, err := client.HibernateAndWait(ctx, mID, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	callsAfterHib := probeCalls.Load()
	time.Sleep(1200 * time.Millisecond)
	if delta := probeCalls.Load() - callsAfterHib; delta != 0 {
		t.Fatalf("expected 0 liveness probes while hibernated, got %d", delta)
	}

	// Wake: liveness probe must resume firing.
	if _, err := client.WakeAndWait(ctx, mID, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && probeCalls.Load() == callsAfterHib {
		time.Sleep(25 * time.Millisecond)
	}
	if probeCalls.Load() == callsAfterHib {
		t.Fatal("expected liveness probe to resume after wake")
	}

	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
}

func TestMultiContainerSidecarSemanticsLogsExecAndReadiness(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var (
		mu             sync.Mutex
		sidecarLaunch  []string
		lastExecEnv    map[string]string
	)
	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, start *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		mu.Lock()
		defer mu.Unlock()
		cmd := start.GetExec().GetCommand()
		if len(cmd) > 0 && cmd[0] == "/bin/sh" {
			sidecarLaunch = append([]string(nil), cmd...)
			return []byte("launched"), nil, 0, nil
		}
		if len(cmd) > 0 && cmd[0] == "/sidecar-ready" {
			return nil, []byte("sidecar still warming"), 1, nil
		}
		lastExecEnv = start.GetExec().GetEnv()
		return []byte("exec-ok"), nil, 0, nil
	})

	p, err := New(Config{
		Client:       client,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "mesh", Name: "multi-0"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "ghcr.io/demo/app:v1",
				},
				{
					Name:    "envoy",
					Image:   "ghcr.io/demo/envoy:v1",
					Command: []string{"/usr/bin/envoy"},
					Args:    []string{"-c", "/etc/envoy.yaml"},
					Env:     []corev1.EnvVar{{Name: "ENVOY_LOG", Value: "info"}},
					ReadinessProbe: &corev1.Probe{
						ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/sidecar-ready"}}},
						PeriodSeconds:    1,
						FailureThreshold: 1,
						TimeoutSeconds:   1,
					},
				},
			},
		},
	}

	ctx := context.Background()
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	got, err := p.GetPod(ctx, "mesh", "multi-0")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Status.ContainerStatuses) != 2 {
		t.Fatalf("expected 2 ContainerStatuses, got %d", len(got.Status.ContainerStatuses))
	}
	if got.Status.ContainerStatuses[0].Name != "app" || !got.Status.ContainerStatuses[0].Ready {
		t.Fatalf("unexpected primary status: %+v", got.Status.ContainerStatuses[0])
	}
	if got.Status.ContainerStatuses[1].Name != "envoy" || got.Status.ContainerStatuses[1].Ready {
		t.Fatalf("expected sidecar envoy Ready=false, got %+v", got.Status.ContainerStatuses[1])
	}
	// PodReady must be False when ANY container is unready!
	for _, c := range got.Status.Conditions {
		if (c.Type == corev1.PodReady || c.Type == corev1.ContainersReady) && c.Status != corev1.ConditionFalse {
			t.Fatalf("expected %s=False while sidecar unready, got %s", c.Type, c.Status)
		}
	}

	// Verify sidecars included in vx-k8s-guest JSON config.
	mID := got.Labels[LabelMachineID]
	mc, err := client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: mID})
	if err != nil {
		t.Fatal(err)
	}
	var guestMeta guestservice.PodMetadata
	foundGuest := false
	for _, svc := range mc.GetInside().GetServices() {
		if svc.GetService() == DefaultGuestServiceName {
			foundGuest = true
			if err := json.Unmarshal([]byte(svc.GetConfig()), &guestMeta); err != nil {
				t.Fatalf("unmarshal guest config: %v", err)
			}
		}
	}
	if !foundGuest || len(guestMeta.Sidecars) != 1 || guestMeta.Sidecars[0].Name != "envoy" {
		t.Fatalf("expected vx-k8s-guest sidecar metadata for envoy, found=%v meta=%+v", foundGuest, guestMeta)
	}
	mu.Lock()
	if len(sidecarLaunch) == 0 || sidecarLaunch[len(sidecarLaunch)-1] != "/etc/envoy.yaml" {
		mu.Unlock()
		t.Fatalf("expected positional sidecar exec wrapper, got %v", sidecarLaunch)
	}
	mu.Unlock()

	// Container log routing & filtering.
	srv.AppendMachineLog(mID, insidepb.Line_STREAM_OUTPUT, "primary app line")
	srv.AppendMachineLog(mID, insidepb.Line_STREAM_OUTPUT, "[sidecar:envoy] proxy started")

	rc, err := p.GetContainerLogs(ctx, "mesh", "multi-0", "app", api.ContainerLogOpts{})
	if err != nil {
		t.Fatal(err)
	}
	primaryLogs, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !strings.Contains(string(primaryLogs), "primary app line") || strings.Contains(string(primaryLogs), "proxy started") {
		t.Fatalf("unexpected primary logs: %q", string(primaryLogs))
	}

	rc, err = p.GetContainerLogs(ctx, "mesh", "multi-0", "envoy", api.ContainerLogOpts{})
	if err != nil {
		t.Fatal(err)
	}
	scLogs, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !strings.Contains(string(scLogs), "[sidecar:envoy] proxy started") || strings.Contains(string(scLogs), "primary app line") {
		t.Fatalf("unexpected sidecar logs: %q", string(scLogs))
	}

	if _, err := p.GetContainerLogs(ctx, "mesh", "multi-0", "does-not-exist", api.ContainerLogOpts{}); !errdefs.IsNotFound(err) {
		t.Fatalf("expected NotFound for unknown container logs, got %v", err)
	}

	// RunInContainer validates container existence and passes container context env.
	if err := p.RunInContainer(ctx, "mesh", "multi-0", "does-not-exist", []string{"true"}, &testAttachIO{}); !errdefs.IsNotFound(err) {
		t.Fatalf("expected NotFound for unknown container exec, got %v", err)
	}
	if err := p.RunInContainer(ctx, "mesh", "multi-0", "envoy", []string{"id"}, &testAttachIO{}); err != nil {
		t.Fatalf("RunInContainer sidecar failed: %v", err)
	}
	mu.Lock()
	if lastExecEnv["VX_CONTAINER"] != "envoy" || lastExecEnv["VX_SIDECAR"] != "envoy" {
		mu.Unlock()
		t.Fatalf("expected sidecar exec env, got %v", lastExecEnv)
	}
	mu.Unlock()
}

func TestSidecarSecretEnvRedactedInGuestJSON(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var (
		mu             sync.Mutex
		sidecarExecEnv map[string]string
	)
	srv.SetExecHandler(func(_ context.Context, _ *clusterpb.Placed, start *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		cmd := start.GetExec().GetCommand()
		if len(cmd) > 0 && cmd[0] == "/bin/sh" {
			mu.Lock()
			sidecarExecEnv = start.GetExec().GetEnv()
			mu.Unlock()
		}
		return []byte("ok"), nil, 0, nil
	})

	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "mesh", Name: "sc-sec"},
		Data: map[string][]byte{
			"TOKEN":   []byte("top-secret-plaintext-token"),
			"STO_REF": []byte("virtax-secret:sto_side/api_key"),
		},
	}
	cmLister, secLister := newTestListers(nil, []*corev1.Secret{sec})
	p, err := New(Config{
		Client:          client,
		ConfigMapLister: cmLister,
		SecretLister:    secLister,
		PollInterval:    5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "mesh", Name: "sec-sidecar"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "app", Image: "ghcr.io/demo/app:v1"},
				{
					Name:    "proxy",
					Image:   "ghcr.io/demo/proxy:v1",
					Command: []string{"/usr/bin/proxy"},
					EnvFrom: []corev1.EnvFromSource{
						{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "sc-sec"}}},
					},
					Env: []corev1.EnvVar{
						{Name: "LOG_LEVEL", Value: "warn"},
					},
				},
			},
		},
	}
	ctx := context.Background()
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}
	got, _ := p.GetPod(ctx, "mesh", "sec-sidecar")
	mc, err := client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: got.Labels[LabelMachineID]})
	if err != nil {
		t.Fatal(err)
	}
	var rawCfg string
	var guestMeta guestservice.PodMetadata
	for _, svc := range mc.GetInside().GetServices() {
		if svc.GetService() == DefaultGuestServiceName {
			rawCfg = svc.GetConfig()
			if err := json.Unmarshal([]byte(rawCfg), &guestMeta); err != nil {
				t.Fatalf("unmarshal guest config: %v", err)
			}
		}
	}
	if strings.Contains(rawCfg, "top-secret-plaintext-token") {
		t.Fatalf("SECURITY LEAK: plaintext K8s Secret leaked into vx-k8s-guest JSON config: %s", rawCfg)
	}
	if len(guestMeta.Sidecars) != 1 {
		t.Fatalf("expected 1 sidecar in guest metadata, got %+v", guestMeta.Sidecars)
	}
	if got := guestMeta.Sidecars[0].Env["TOKEN"]; got != "<redacted:secret>" {
		t.Fatalf("expected TOKEN redacted in guest JSON, got %q", got)
	}
	if got := guestMeta.Sidecars[0].Env["STO_REF"]; got != "<virtax-secret:sto_side/api_key>" {
		t.Fatalf("expected STO_REF placeholder in guest JSON, got %q", got)
	}
	if got := guestMeta.Sidecars[0].Env["LOG_LEVEL"]; got != "warn" {
		t.Fatalf("expected non-secret LOG_LEVEL=warn in guest JSON, got %q", got)
	}

	mu.Lock()
	defer mu.Unlock()
	if sidecarExecEnv["TOKEN"] != "top-secret-plaintext-token" {
		t.Fatalf("expected runtime exec env to deliver TOKEN secret value, got %v", sidecarExecEnv["TOKEN"])
	}
	if _, leakedPlaceholder := sidecarExecEnv["STO_REF"]; leakedPlaceholder {
		t.Fatalf("expected write-only virtax-secret placeholder omitted from exec env, got %q", sidecarExecEnv["STO_REF"])
	}
}
