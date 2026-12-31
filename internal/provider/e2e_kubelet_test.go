package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/virtual-kubelet/virtual-kubelet/node"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

func TestE2EVirtualKubeletFullLifecycle(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	goroutinesBefore := runtime.NumGoroutine()

	const nodeName = "virtax-e2e-0"

	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	vxClient, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer vxClient.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nw, err := vxClient.Networks.Create(ctx, &networkpb.CreateRequest{
		Described: &machinepb.Described{Name: strPtr("e2e-net")},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Track StartupProbe + ReadinessProbe gating order and verify 0 Points exist
	// while ReadinessProbe is still returning non-zero.
	var (
		probeMu           sync.Mutex
		probeOrder        []string
		readinessAttempts atomic.Int32
		pointsDuringFail  atomic.Int32
	)
	srv.SetExecHandler(func(eCtx context.Context, _ *clusterpb.Placed, start *insidepb.ExecStart, _ []byte) ([]byte, []byte, int32, error) {
		cmd := start.GetExec().GetCommand()
		if len(cmd) == 0 {
			return []byte("ok"), nil, 0, nil
		}
		switch cmd[0] {
		case "/bin/startup-check":
			probeMu.Lock()
			probeOrder = append(probeOrder, "startup:ok")
			probeMu.Unlock()
			return []byte("started"), nil, 0, nil
		case "/bin/readiness-check":
			n := readinessAttempts.Add(1)
			if n == 1 {
				pts, pErr := vxClient.Points.List(eCtx, &pointpb.ListRequest{})
				if pErr == nil {
					pointsDuringFail.Store(int32(len(pts.GetPoints())))
				}
				probeMu.Lock()
				probeOrder = append(probeOrder, "readiness:fail")
				probeMu.Unlock()
				return nil, []byte("warming cache"), 1, nil
			}
			probeMu.Lock()
			probeOrder = append(probeOrder, "readiness:ok")
			probeMu.Unlock()
			return []byte("ready"), nil, 0, nil
		default:
			return []byte("sidecar-launched"), nil, 0, nil
		}
	})

	kubeClient := fake.NewClientset()
	podFactory := informers.NewSharedInformerFactoryWithOptions(
		kubeClient,
		0,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", nodeName).String()
		}),
	)
	scmFactory := informers.NewSharedInformerFactory(kubeClient, 0)

	prov, err := New(Config{
		Client:            vxClient,
		NodeName:          nodeName,
		Zone:              "e2e-zone",
		DefaultNetworkID:  nw.GetId(),
		ConfigMapLister:   scmFactory.Core().V1().ConfigMaps().Lister(),
		SecretLister:      scmFactory.Core().V1().Secrets().Lister(),
		PollInterval:      5 * time.Millisecond,
		ReaperInterval:    25 * time.Millisecond,
		ReconcileInterval: 500 * time.Millisecond,
		Logger:            newTestLogger(t),
	})
	if err != nil {
		t.Fatal(err)
	}

	certFile, keyFile := writeSelfSignedCert(t)
	kubeletAddr, kubeletErrCh, err := prov.StartKubeletServer(ctx, KubeletServerConfig{
		Addr:     "127.0.0.1:0",
		CertFile: certFile,
		KeyFile:  keyFile,
		Debug:    true,
	})
	if err != nil {
		t.Fatalf("StartKubeletServer: %v", err)
	}

	nodeObj := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	if err := prov.ConfigureNode(ctx, nodeObj); err != nil {
		t.Fatal(err)
	}

	nodeCtrl, err := node.NewNodeController(
		prov,
		nodeObj,
		kubeClient.CoreV1().Nodes(),
		node.WithNodeEnableLeaseV1(kubeClient.CoordinationV1().Leases(corev1.NamespaceNodeLease), 40),
		node.WithNodePingInterval(100*time.Millisecond),
		node.WithNodeStatusUpdateInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}

	broadcaster := record.NewBroadcaster()
	watch := broadcaster.StartLogging(func(format string, args ...interface{}) {
		t.Logf("K8S-EVENT: "+format, args...)
	})
	defer watch.Stop()
	defer broadcaster.Shutdown()
	recorder := broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "vx-kubelet-e2e", Host: nodeName})

	podCtrl, err := node.NewPodController(node.PodControllerConfig{
		PodClient:                 kubeClient.CoreV1(),
		PodInformer:               podFactory.Core().V1().Pods(),
		ConfigMapInformer:         scmFactory.Core().V1().ConfigMaps(),
		SecretInformer:            scmFactory.Core().V1().Secrets(),
		ServiceInformer:           scmFactory.Core().V1().Services(),
		EventRecorder:             recorder,
		Provider:                  prov,
		SkipDownwardAPIResolution: true,
		PodEventFilterFunc: func(_ context.Context, pod *corev1.Pod) bool {
			return pod.Spec.NodeName == nodeName
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var bg sync.WaitGroup
	bg.Add(3)
	go func() {
		defer bg.Done()
		prov.RunReaper(ctx)
	}()
	go func() {
		defer bg.Done()
		if err := nodeCtrl.Run(ctx); err != nil && ctx.Err() == nil {
			t.Logf("nodeCtrl.Run error: %v", err)
		}
	}()
	go func() {
		defer bg.Done()
		if err := podCtrl.Run(ctx, 4); err != nil && ctx.Err() == nil {
			t.Logf("podCtrl.Run error: %v", err)
		}
	}()

	podFactory.Start(ctx.Done())
	scmFactory.Start(ctx.Done())
	var shutdownOnce sync.Once
	shutdownAll := func() {
		shutdownOnce.Do(func() {
			cancel()
			<-kubeletErrCh
			prov.Wait()
			bg.Wait()
		})
	}
	defer shutdownAll()

	if !cache.WaitForCacheSync(
		ctx.Done(),
		podFactory.Core().V1().Pods().Informer().HasSynced,
		scmFactory.Core().V1().ConfigMaps().Informer().HasSynced,
		scmFactory.Core().V1().Secrets().Informer().HasSynced,
		scmFactory.Core().V1().Services().Informer().HasSynced,
	) {
		t.Fatal("timed out waiting for informer cache sync")
	}

	select {
	case <-podCtrl.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for PodController.Ready()")
	}

	// 1. Node registers as Ready=True with live Virtax CPU/Memory capacity.
	waitForCondition(t, 5*time.Second, "node Ready=True with Virtax capacity", func() bool {
		n, gErr := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if gErr != nil {
			return false
		}
		if n.Status.Capacity.Cpu().Value() != 128 || n.Status.Capacity.Memory().Value() != int64(512)<<30 {
			return false
		}
		for _, c := range n.Status.Conditions {
			if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
				return true
			}
		}
		return false
	})

	// 2. Create ConfigMap + Secret and wait for informer listers to observe them.
	if _, err := kubeClient.CoreV1().ConfigMaps("default").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "e2e-cfg"},
		Data: map[string]string{
			"APP_ENV":    "e2e-prod",
			"config.txt": "mode=fast\n",
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kubeClient.CoreV1().Secrets("default").Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "e2e-sec"},
		Data: map[string][]byte{
			"API_SECRET": []byte("super-secret-value"),
			"token.txt":  []byte("tok-e2e-123"),
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, "ConfigMap and Secret cached in informers", func() bool {
		_, cmErr := scmFactory.Core().V1().ConfigMaps().Lister().ConfigMaps("default").Get("e2e-cfg")
		_, secErr := scmFactory.Core().V1().Secrets().Lister().Secrets("default").Get("e2e-sec")
		return cmErr == nil && secErr == nil
	})

	makeE2EPod := func(name, exposeHost, hibernateAfter string) *corev1.Pod {
		ann := map[string]string{
			annotations.Egress:            "10.0.0.0/8",
			annotations.CheckpointOnReady: "true",
		}
		if exposeHost != "" {
			ann[annotations.ExposeHost] = exposeHost
		}
		if hibernateAfter != "" {
			ann[annotations.HibernateAfter] = hibernateAfter
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   "default",
				Name:        name,
				Annotations: ann,
			},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				Volumes: []corev1.Volume{
					{
						Name: "cfg",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-cfg"},
							},
						},
					},
					{
						Name: "sec",
						VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{SecretName: "e2e-sec"},
						},
					},
				},
				Containers: []corev1.Container{
					{
						Name:  "app",
						Image: "ghcr.io/demo/e2e-app:v1",
						Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
						EnvFrom: []corev1.EnvFromSource{
							{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-cfg"}}},
							{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-sec"}}},
						},
						Env: []corev1.EnvVar{
							{
								Name: "POD_NAME",
								ValueFrom: &corev1.EnvVarSource{
									FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
								},
							},
							{
								Name: "CFG_VAL",
								ValueFrom: &corev1.EnvVarSource{
									ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
										LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-cfg"},
										Key:                  "APP_ENV",
									},
								},
							},
							{
								Name: "SEC_VAL",
								ValueFrom: &corev1.EnvVarSource{
									SecretKeyRef: &corev1.SecretKeySelector{
										LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-sec"},
										Key:                  "API_SECRET",
									},
								},
							},
						},
						VolumeMounts: []corev1.VolumeMount{
							{Name: "cfg", MountPath: "/etc/e2e-cfg"},
							{Name: "sec", MountPath: "/etc/e2e-sec"},
						},
						StartupProbe: &corev1.Probe{
							ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/startup-check"}}},
							PeriodSeconds:    1,
							FailureThreshold: 3,
							TimeoutSeconds:   1,
						},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/readiness-check"}}},
							PeriodSeconds:    1,
							FailureThreshold: 3,
							TimeoutSeconds:   1,
						},
					},
					{
						Name:    "envoy",
						Image:   "ghcr.io/demo/envoy:v1",
						Command: []string{"/usr/bin/envoy"},
					},
				},
			},
		}
	}

	leaderSpec := makeE2EPod("e2e-leader", "e2e-app.virtax.dev", "120ms")
	if _, err := kubeClient.CoreV1().Pods("default").Create(ctx, leaderSpec, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// 3. Verify ReadinessProbe gated Point capture, vx-k8s-guest attached,
	// Fs.Write projected files, trailing ACTION_DENY 0.0.0.0/0, and 2 ContainerStatuses.
	deadlineLeader := time.Now().Add(8 * time.Second)
	leaderReady := false
	for time.Now().Before(deadlineLeader) {
		pod, gErr := kubeClient.CoreV1().Pods("default").Get(ctx, "e2e-leader", metav1.GetOptions{})
		if gErr == nil && pod.Status.Phase == corev1.PodRunning && len(pod.Status.ContainerStatuses) == 2 {
			for _, c := range pod.Status.Conditions {
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					leaderReady = true
					break
				}
			}
		}
		if leaderReady {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !leaderReady {
		pod, _ := kubeClient.CoreV1().Pods("default").Get(ctx, "e2e-leader", metav1.GetOptions{})
		infPod, infErr := podFactory.Core().V1().Pods().Lister().Pods("default").Get("e2e-leader")
		provPod, pErr := prov.GetPod(ctx, "default", "e2e-leader")
		evs, _ := kubeClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		probeMu.Lock()
		po := append([]string(nil), probeOrder...)
		probeMu.Unlock()
		mcs, _ := vxClient.Machines.List(ctx, &machinecontrolpb.ListRequest{})
		t.Fatalf("e2e-leader not ready: k8sPhase=%s k8sReason=%q k8sMsg=%q k8sCS=%d infPod=%v infErr=%v provErr=%v provPod=%v probeOrder=%v events=%d qLen=%d qInProc=%d machines=%d",
			pod.Status.Phase, pod.Status.Reason, pod.Status.Message, len(pod.Status.ContainerStatuses), infPod != nil, infErr, pErr, provPod != nil, po, len(evs.Items),
			podCtrl.SyncPodsFromKubernetesQueueLen(), podCtrl.SyncPodsFromKubernetesQueueItemsBeingProcessedLen(), len(mcs.GetMachines()))
	}

	probeMu.Lock()
	orderStr := strings.Join(probeOrder, ",")
	probeMu.Unlock()
	if !strings.HasPrefix(orderStr, "startup:ok,readiness:fail,readiness:ok") {
		t.Fatalf("unexpected probe gate sequence: %q", orderStr)
	}
	if pointsDuringFail.Load() != 0 {
		t.Fatalf("Point capture was NOT gated by ReadinessProbe (saw %d points during fail)", pointsDuringFail.Load())
	}

	leaderProv, err := prov.GetPod(ctx, "default", "e2e-leader")
	if err != nil {
		t.Fatal(err)
	}
	leaderMID := leaderProv.Labels[LabelMachineID]
	leaderMC, err := vxClient.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: leaderMID})
	if err != nil {
		t.Fatal(err)
	}

	// Verify env projection.
	envMap := leaderMC.GetInside().GetEnvironment().GetEnv()
	if envMap["APP_ENV"].GetValue() != "e2e-prod" ||
		envMap["API_SECRET"].GetValue() != "super-secret-value" ||
		envMap["POD_NAME"].GetValue() != "e2e-leader" ||
		envMap["CFG_VAL"].GetValue() != "e2e-prod" ||
		envMap["SEC_VAL"].GetValue() != "super-secret-value" {
		t.Fatalf("unexpected resolved env on leader machine: %+v", envMap)
	}

	// Verify Fs.Write projected files.
	if f, _, ok := srv.GetMachineFileForTest(leaderMID, "/etc/e2e-cfg/config.txt"); !ok || string(f) != "mode=fast\n" {
		t.Fatalf("ConfigMap file missing or mismatched: ok=%v data=%q", ok, string(f))
	}
	if f, _, ok := srv.GetMachineFileForTest(leaderMID, "/etc/e2e-sec/token.txt"); !ok || string(f) != "tok-e2e-123" {
		t.Fatalf("Secret file missing or mismatched: ok=%v data=%q", ok, string(f))
	}

	// Verify explicit trailing ACTION_DENY 0.0.0.0/0 on eBPF egress rules.
	var gotEgressRules []*machinepb.Rule
	for _, dev := range leaderMC.GetShape().GetDevices() {
		if n := dev.GetNet(); n != nil {
			gotEgressRules = n.GetEgress().GetRules().GetRules()
		}
	}
	if len(gotEgressRules) != 2 ||
		gotEgressRules[0].GetAction() != machinepb.Rule_ACTION_ALLOW || gotEgressRules[0].GetTo() != "10.0.0.0/8" ||
		gotEgressRules[1].GetAction() != machinepb.Rule_ACTION_DENY || gotEgressRules[1].GetTo() != "0.0.0.0/0" {
		t.Fatalf("expected [ALLOW 10.0.0.0/8, DENY 0.0.0.0/0], got %+v", gotEgressRules)
	}

	// Verify vx-k8s-guest attached in Inside.Services with sidecar metadata.
	var guestMeta guestservice.PodMetadata
	guestAttached := false
	for _, svc := range leaderMC.GetInside().GetServices() {
		if svc.GetService() == DefaultGuestServiceName {
			guestAttached = true
			if err := json.Unmarshal([]byte(svc.GetConfig()), &guestMeta); err != nil {
				t.Fatalf("decode guest config: %v", err)
			}
		}
	}
	if !guestAttached || len(guestMeta.Sidecars) != 1 || guestMeta.Sidecars[0].Name != "envoy" {
		t.Fatalf("expected vx-k8s-guest with envoy sidecar, attached=%v meta=%+v", guestAttached, guestMeta)
	}

	// 4. Spawn 5 replica Pods concurrently -> verify 1 capture + 5 point_clone replicas.
	const numReplicas = 5
	var repWG sync.WaitGroup
	repErrs := make([]error, numReplicas)
	for i := 0; i < numReplicas; i++ {
		repWG.Add(1)
		go func(idx int) {
			defer repWG.Done()
			rep := makeE2EPod(fmt.Sprintf("e2e-rep-%d", idx), "", "")
			_, repErrs[idx] = kubeClient.CoreV1().Pods("default").Create(ctx, rep, metav1.CreateOptions{})
		}(i)
	}
	repWG.Wait()
	for i, rErr := range repErrs {
		if rErr != nil {
			t.Fatalf("create replica %d: %v", i, rErr)
		}
	}

	waitForCondition(t, 8*time.Second, "all 6 pods Running/Ready=True", func() bool {
		list, lErr := kubeClient.CoreV1().Pods("default").List(ctx, metav1.ListOptions{})
		if lErr != nil || len(list.Items) != 1+numReplicas {
			return false
		}
		for _, pod := range list.Items {
			if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) != 2 {
				return false
			}
		}
		return true
	})

	if st := prov.Cache().Stats(); st.Captures != 1 {
		t.Fatalf("expected exactly 1 single-flight capture, got %d", st.Captures)
	}
	provPods, _ := prov.GetPods(ctx)
	clones := 0
	for _, pp := range provPods {
		if pp.Labels[LabelBootMode] == "point_clone" {
			clones++
		}
	}
	if clones != numReplicas {
		t.Fatalf("expected %d point_clone replicas, got %d", numReplicas, clones)
	}

	// 5. Hit real Kubelet HTTPS API endpoints (/runningpods/, /containerLogs/..., /stats/summary).
	srv.AppendMachineLog(leaderMID, insidepb.Line_STREAM_OUTPUT, "e2e primary listening")
	srv.AppendMachineLog(leaderMID, insidepb.Line_STREAM_OUTPUT, "[sidecar:envoy] e2e sidecar ready")

	hc := newTestTLSClient(t, certFile, 5*time.Second)
	baseURL := "https://" + kubeletAddr

	resp, err := hc.Get(baseURL + "/runningpods/")
	if err != nil {
		t.Fatal(err)
	}
	var runningList corev1.PodList
	if err := json.NewDecoder(resp.Body).Decode(&runningList); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(runningList.Items) != 1+numReplicas {
		t.Fatalf("/runningpods/ status=%d len=%d, want 200 and %d", resp.StatusCode, len(runningList.Items), 1+numReplicas)
	}

	resp, err = hc.Get(baseURL + "/containerLogs/default/e2e-leader/app")
	if err != nil {
		t.Fatal(err)
	}
	appLogs, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(appLogs), "e2e primary listening") || strings.Contains(string(appLogs), "e2e sidecar ready") {
		t.Fatalf("unexpected primary /containerLogs status=%d body=%q", resp.StatusCode, string(appLogs))
	}

	resp, err = hc.Get(baseURL + "/containerLogs/default/e2e-leader/envoy")
	if err != nil {
		t.Fatal(err)
	}
	scLogs, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(scLogs), "[sidecar:envoy] e2e sidecar ready") || strings.Contains(string(scLogs), "e2e primary listening") {
		t.Fatalf("unexpected sidecar /containerLogs status=%d body=%q", resp.StatusCode, string(scLogs))
	}

	resp, err = hc.Get(baseURL + "/stats/summary")
	if err != nil {
		t.Fatal(err)
	}
	var summary statsv1alpha1.Summary
	if err := json.NewDecoder(resp.Body).Decode(&summary); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || summary.Node.NodeName != nodeName || len(summary.Pods) != 1+numReplicas {
		t.Fatalf("/stats/summary status=%d node=%q pods=%d", resp.StatusCode, summary.Node.NodeName, len(summary.Pods))
	}

	// 6. Wait for idle hibernation -> VirtaxHibernated=True -> SimulateWakeOnRequest -> False.
	// Note: annotations.ParseHibernateAfter intentionally clamps "120ms" up to
	// annotations.MinHibernateAfter (5s), so allow 8s for reaper + status sync.
	waitForCondition(t, 8*time.Second, "e2e-leader VirtaxHibernated=True (after 5s MinHibernateAfter clamp)", func() bool {
		pod, gErr := kubeClient.CoreV1().Pods("default").Get(ctx, "e2e-leader", metav1.GetOptions{})
		if gErr != nil {
			return false
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == ConditionHibernated && c.Status == corev1.ConditionTrue {
				return true
			}
		}
		return false
	})

	if _, err := srv.SimulateWakeOnRequest(ctx, "e2e-app.virtax.dev"); err != nil {
		t.Fatalf("SimulateWakeOnRequest: %v", err)
	}
	waitForCondition(t, 5*time.Second, "e2e-leader VirtaxHibernated=False after wake", func() bool {
		pod, gErr := kubeClient.CoreV1().Pods("default").Get(ctx, "e2e-leader", metav1.GetOptions{})
		if gErr != nil {
			return false
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == ConditionHibernated && c.Status == corev1.ConditionFalse {
				return true
			}
		}
		return false
	})

	// 7. Patch virtax.dev/live-move -> verify migration + last-move-pause-ms updated.
	moveTarget := "worker-2"
	if leaderMC.GetOn() == "worker-2" {
		moveTarget = "worker-1"
	}
	patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, annotations.LiveMove, moveTarget))
	if _, err := kubeClient.CoreV1().Pods("default").Patch(ctx, "e2e-leader", types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		t.Fatalf("patch live-move: %v", err)
	}
	waitForCondition(t, 5*time.Second, "e2e-leader live-moved with last-move-pause-ms", func() bool {
		mc, gErr := vxClient.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: leaderMID})
		if gErr != nil || mc.GetOn() != moveTarget {
			return false
		}
		pp, pErr := prov.GetPod(ctx, "default", "e2e-leader")
		return pErr == nil && pp.Annotations[annotations.LastMovePauseMs] != ""
	})

	// 8. Delete all pods via kubeClient -> verify 0 machines, 0 leaked unfrozen disks, 0 goroutine leaks.
	allPods, err := kubeClient.CoreV1().Pods("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, pod := range allPods.Items {
		if err := kubeClient.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete pod %s: %v", pod.Name, err)
		}
	}

	waitForCondition(t, 8*time.Second, "all machines removed after Pod deletions", func() bool {
		mcs, lErr := vxClient.Machines.List(ctx, &machinecontrolpb.ListRequest{})
		return lErr == nil && len(mcs.GetMachines()) == 0
	})

	dks, err := vxClient.Disks.List(ctx, &diskpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	pts, err := vxClient.Points.List(ctx, &pointpb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	ptDisks := make(map[string]struct{})
	for _, pt := range pts.GetPoints() {
		for _, pd := range pt.GetDisks() {
			ptDisks[pd.GetDisk()] = struct{}{}
		}
	}
	for _, dk := range dks.GetDisks() {
		if _, isPtDisk := ptDisks[dk.GetId()]; !isPtDisk || !dk.GetFrozen() {
			t.Fatalf("leaked disk %s (frozen=%v, referencedByPoint=%v)", dk.GetId(), dk.GetFrozen(), isPtDisk)
		}
	}

	// Graceful shutdown & goroutine leak check.
	shutdownAll()
	_ = vxClient.Close()
	srv.Close()

	deadline := time.Now().Add(2 * time.Second)
	var goroutinesAfter int
	for time.Now().Before(deadline) {
		runtime.GC()
		goroutinesAfter = runtime.NumGoroutine()
		if goroutinesAfter <= goroutinesBefore+4 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine leak after E2E teardown: before=%d after=%d", goroutinesBefore, goroutinesAfter)
}

func newTestLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.NewTextHandler(testLogWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type testLogWriter struct{ t *testing.T }

func (w testLogWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}
