package provider

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

func newTestListers(cms []*corev1.ConfigMap, secs []*corev1.Secret) (corev1listers.ConfigMapLister, corev1listers.SecretLister) {
	cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, cm := range cms {
		_ = cmIdx.Add(cm)
	}
	secIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, s := range secs {
		_ = secIdx.Add(s)
	}
	return corev1listers.NewConfigMapLister(cmIdx), corev1listers.NewSecretLister(secIdx)
}

func TestGuestServiceEnvSecretsVolumesAndEmptyDir(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "cfg"},
		Data: map[string]string{
			"APP_MODE":    "from-cm",
			"OVERRIDE_ME": "stale",
			"config.yaml": "listen: :8080\n",
		},
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "creds"},
		Data: map[string][]byte{
			"API_TOKEN": []byte("k8s-secret-val"),
			"DB_PASS":   []byte("virtax-secret:sto_prod/db_password"),
			"tls.key":   []byte("PRIVATE-KEY-BYTES"),
		},
	}
	cmLister, secLister := newTestListers([]*corev1.ConfigMap{cm}, []*corev1.Secret{sec})

	p, err := New(Config{
		Client:          client,
		NodeName:        "virtax-eu-1",
		Zone:            "eu-1",
		ConfigMapLister: cmLister,
		SecretLister:    secLister,
		PollInterval:    5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	optTrue := true
	mode0400 := int32(0o400)
	scratchLimit := resource.MustParse("256Mi")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "app",
			Name:        "api-0",
			UID:         types.UID("uid-12345"),
			Labels:      map[string]string{"tier": "backend"},
			Annotations: map[string]string{annotations.CheckpointOnReady: "true"},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{
					Name: "cfg-vol",
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cfg"},
							Items: []corev1.KeyToPath{
								{Key: "config.yaml", Path: "app.yaml"},
							},
						},
					},
				},
				{
					Name: "sec-vol",
					VolumeSource: corev1.VolumeSource{
						Secret: &corev1.SecretVolumeSource{
							SecretName:  "creds",
							DefaultMode: &mode0400,
							Items: []corev1.KeyToPath{
								{Key: "tls.key", Path: "tls.key"},
							},
						},
					},
				},
				{
					Name: "scratch",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &scratchLimit},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:  "api",
					Image: "ghcr.io/demo/api:v2",
					EnvFrom: []corev1.EnvFromSource{
						{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cfg"}}},
						{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}}},
						{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "missing"}, Optional: &optTrue}},
					},
					Env: []corev1.EnvVar{
						{Name: "OVERRIDE_ME", Value: "direct-wins"},
						{Name: "VIRTAX_DIRECT", Value: "virtax-secret:sto_core/signing_key"},
						{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
						{Name: "POD_NS", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
						{Name: "POD_UID", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.uid"}}},
						{Name: "NODE_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"}}},
						{Name: "CM_REF", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "cfg"}, Key: "APP_MODE"}}},
						{Name: "MISSING_OPT", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "nope"}, Key: "k", Optional: &optTrue}}},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "cfg-vol", MountPath: "/etc/app"},
						{Name: "sec-vol", MountPath: "/etc/tls"},
						{Name: "scratch", MountPath: "/var/scratch"},
					},
				},
			},
		},
	}

	ctx := context.Background()
	if err := p.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod failed: %v", err)
	}
	gotPod, err := p.GetPod(ctx, "app", "api-0")
	if err != nil {
		t.Fatal(err)
	}
	mID := gotPod.Labels[LabelMachineID]
	mc, err := client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: mID})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Verify vx-k8s-guest attached in Inside.Services with Downward API JSON.
	svcs := mc.GetInside().GetServices()
	if len(svcs) != 1 || svcs[0].GetService() != DefaultGuestServiceName {
		t.Fatalf("expected Inside.Services=[%s], got %+v", DefaultGuestServiceName, svcs)
	}
	var guestMeta guestservice.PodMetadata
	if err := json.Unmarshal([]byte(svcs[0].GetConfig()), &guestMeta); err != nil {
		t.Fatalf("invalid guest service JSON: %v", err)
	}
	if guestMeta.PodName != "api-0" || guestMeta.PodNamespace != "app" || guestMeta.PodUID != "uid-12345" || guestMeta.Labels["tier"] != "backend" {
		t.Fatalf("unexpected guest metadata: %+v", guestMeta)
	}

	// 2. Verify EnvFrom + direct override + Downward API + EnvValue_Secret (sto_*).
	env := mc.GetInside().GetEnvironment().GetEnv()
	if env["APP_MODE"].GetValue() != "from-cm" {
		t.Fatalf("APP_MODE = %q, want from-cm", env["APP_MODE"].GetValue())
	}
	if env["OVERRIDE_ME"].GetValue() != "direct-wins" {
		t.Fatalf("OVERRIDE_ME = %q, want direct-wins", env["OVERRIDE_ME"].GetValue())
	}
	if env["API_TOKEN"].GetValue() != "k8s-secret-val" {
		t.Fatalf("API_TOKEN = %q, want k8s-secret-val", env["API_TOKEN"].GetValue())
	}
	if env["POD_NAME"].GetValue() != "api-0" || env["POD_NS"].GetValue() != "app" || env["POD_UID"].GetValue() != "uid-12345" || env["NODE_NAME"].GetValue() != "virtax-eu-1" {
		t.Fatalf("Downward API mismatch: name=%q ns=%q uid=%q node=%q",
			env["POD_NAME"].GetValue(), env["POD_NS"].GetValue(), env["POD_UID"].GetValue(), env["NODE_NAME"].GetValue())
	}
	if env["CM_REF"].GetValue() != "from-cm" {
		t.Fatalf("CM_REF = %q, want from-cm", env["CM_REF"].GetValue())
	}
	if secRef := env["DB_PASS"].GetSecret(); secRef == nil || secRef.GetStore() != "sto_prod" || secRef.GetName() != "db_password" {
		t.Fatalf("DB_PASS expected EnvValue_Secret sto_prod/db_password, got %+v", env["DB_PASS"])
	}
	if secRef := env["VIRTAX_DIRECT"].GetSecret(); secRef == nil || secRef.GetStore() != "sto_core" || secRef.GetName() != "signing_key" {
		t.Fatalf("VIRTAX_DIRECT expected EnvValue_Secret sto_core/signing_key, got %+v", env["VIRTAX_DIRECT"])
	}

	// 3. Verify Fs.Write projected files & modes.
	cfgData, cfgMode, ok := srv.GetMachineFileForTest(mID, "/etc/app/app.yaml")
	if !ok || string(cfgData) != "listen: :8080\n" || cfgMode != 0o644 {
		t.Fatalf("config file mismatch: ok=%v mode=%#o data=%q", ok, cfgMode, string(cfgData))
	}
	keyData, keyMode, ok := srv.GetMachineFileForTest(mID, "/etc/tls/tls.key")
	if !ok || string(keyData) != "PRIVATE-KEY-BYTES" || keyMode != 0o400 {
		t.Fatalf("secret file mismatch: ok=%v mode=%#o data=%q", ok, keyMode, string(keyData))
	}

	// 4. Verify EmptyDir disk plugged onto leader VM (after warm Point capture)
	// and removed cleanly on DeletePod.
	var emptyDiskID string
	for _, dev := range mc.GetShape().GetDevices() {
		if b := dev.GetBlock(); b != nil && b.GetName() == "scratch" {
			emptyDiskID = b.GetDisk()
			if b.GetMountAt() != "/var/scratch" {
				t.Fatalf("EmptyDir mountAt = %q, want /var/scratch", b.GetMountAt())
			}
		}
	}
	if emptyDiskID == "" {
		t.Fatal("expected EmptyDir block device 'scratch' to be attached")
	}
	if err := p.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod failed: %v", err)
	}
	if _, err := client.Disks.Get(ctx, &diskpb.GetRequest{Disk: emptyDiskID}); err == nil {
		t.Fatalf("expected EmptyDir disk %q to be deleted during DeletePod", emptyDiskID)
	}
}

func TestVolumePathTraversalRejectedAndDisableGuestService(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "evil"},
		Data:       map[string]string{"ok": "1"},
	}
	cmLister, secLister := newTestListers([]*corev1.ConfigMap{cm}, nil)
	p, err := New(Config{
		Client:              client,
		ConfigMapLister:     cmLister,
		SecretLister:        secLister,
		DisableGuestService: true,
		PollInterval:        5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	badPod := newTestPod("default", "trav", "ghcr.io/demo/app:v1", nil)
	badPod.Spec.Volumes = []corev1.Volume{
		{
			Name: "evil",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "evil"},
					Items:                []corev1.KeyToPath{{Key: "ok", Path: "../../etc/cron.d/pwn"}},
				},
			},
		},
	}
	badPod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "evil", MountPath: "/etc/app"}}
	if err := p.CreatePod(context.Background(), badPod); err == nil {
		t.Fatal("expected '..' path traversal in volume projection to be rejected")
	}

	cleanPod := newTestPod("default", "bare", "ghcr.io/demo/bare:v1", nil)
	if err := p.CreatePod(context.Background(), cleanPod); err != nil {
		t.Fatalf("bare CreatePod failed: %v", err)
	}
	got, _ := p.GetPod(context.Background(), "default", "bare")
	mc, err := client.Machines.Get(context.Background(), &machinecontrolpb.GetRequest{Machine: got.Labels[LabelMachineID]})
	if err != nil {
		t.Fatal(err)
	}
	if len(mc.GetInside().GetServices()) != 0 {
		t.Fatalf("expected no guest service when DisableGuestService=true, got %+v", mc.GetInside().GetServices())
	}
}

func TestEnvFromMalformedVirtaxSecretFailsClosed(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "bad-cm"},
		Data:       map[string]string{"DB_PASS": "virtax-secret:../escape"},
	}
	badSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "bad-sec"},
		Data:       map[string][]byte{"API_KEY": []byte("virtax-secret:missing-slash")},
	}
	cmLister, secLister := newTestListers([]*corev1.ConfigMap{badCM}, []*corev1.Secret{badSec})
	p, err := New(Config{
		Client:          client,
		ConfigMapLister: cmLister,
		SecretLister:    secLister,
		PollInterval:    5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	cmPod := newTestPod("app", "bad-cm-pod", "ghcr.io/demo/app:v1", nil)
	cmPod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{
		{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "bad-cm"}}},
	}
	if err := p.CreatePod(context.Background(), cmPod); err == nil {
		t.Fatal("expected malformed virtax-secret ref in EnvFrom ConfigMapRef to fail closed")
	}

	secPod := newTestPod("app", "bad-sec-pod", "ghcr.io/demo/app:v1", nil)
	secPod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{
		{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "bad-sec"}}},
	}
	if err := p.CreatePod(context.Background(), secPod); err == nil {
		t.Fatal("expected malformed virtax-secret ref in EnvFrom SecretRef to fail closed")
	}
}
