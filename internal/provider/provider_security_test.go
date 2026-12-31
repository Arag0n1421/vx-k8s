package provider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/internal/provider"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type limitedStdinAttach struct {
	stdin io.Reader
}

func (a limitedStdinAttach) Stdin() io.Reader                  { return a.stdin }
func (a limitedStdinAttach) Stdout() io.WriteCloser            { return nil }
func (a limitedStdinAttach) Stderr() io.WriteCloser            { return nil }
func (a limitedStdinAttach) TTY() bool                         { return false }
func (a limitedStdinAttach) Resize() <-chan api.TermSize       { return nil }

func TestMultiTenantForkAndExposeHostIsolation(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	prov, err := provider.New(provider.Config{Client: client, PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed pod in team-a claiming shared.virtax.dev.
	seed := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-a",
			Name:      "secret-app",
			Annotations: map[string]string{
				annotations.CheckpointOnReady: "true",
				annotations.ExposeHost:        "shared.virtax.dev",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ghcr.io/virtax/api:v1"}},
		},
	}
	if err := prov.CreatePod(ctx, seed); err != nil {
		t.Fatalf("seed CreatePod failed: %v", err)
	}

	// Cross-namespace fork from team-b MUST be denied by default.
	attackerFork := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-b",
			Name:      "steal-mem",
			Annotations: map[string]string{
				annotations.ForkFrom: "team-a/secret-app",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ghcr.io/virtax/api:v1"}},
		},
	}
	if err := prov.CreatePod(ctx, attackerFork); err == nil {
		t.Fatal("expected cross-namespace fork-from to be denied by default")
	}

	// Hostname hijacking from team-b MUST be denied.
	attackerHost := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-b",
			Name:      "hijack-host",
			Annotations: map[string]string{
				annotations.ExposeHost: "shared.virtax.dev",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ghcr.io/virtax/api:v1"}},
		},
	}
	if err := prov.CreatePod(ctx, attackerHost); err == nil {
		t.Fatal("expected duplicate expose-host across namespaces to be denied")
	}

	// Controller-owned annotations cannot be spoofed via UpdatePod.
	spoof := seed.DeepCopy()
	spoof.Annotations[annotations.LastMovePauseMs] = "99999"
	spoof.Annotations[annotations.Prefix+"last-point-error"] = "spoofed"
	if err := prov.UpdatePod(ctx, spoof); err != nil {
		t.Fatalf("UpdatePod failed: %v", err)
	}
	got, err := prov.GetPod(ctx, "team-a", "secret-app")
	if err != nil {
		t.Fatal(err)
	}
	if got.Annotations[annotations.LastMovePauseMs] == "99999" || got.Annotations[annotations.Prefix+"last-point-error"] == "spoofed" {
		t.Fatalf("controller-owned annotations were overwritten: %v", got.Annotations)
	}

	// Oversized exec stdin (>16 MiB) is rejected before hitting gRPC.
	oversized := bytes.NewReader(make([]byte, (16<<20)+1))
	if err := prov.RunInContainer(ctx, "team-a", "secret-app", "app", []string{"cat"}, limitedStdinAttach{stdin: oversized}); err == nil {
		t.Fatal("expected oversized exec stdin to be rejected")
	}
}

func TestReadyzDoesNotLeakInternalErrors(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Inject internal error string containing secret-like path/topology.
	srv.Faults.InjectUnavailable("/virtax.control.cluster.Cluster/Version", 5)

	prov, err := provider.New(provider.Config{Client: client, PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	prov.HTTPHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "injected") || strings.Contains(body, "/virtax.control") {
		t.Fatalf("/readyz leaked internal RPC error details: %s", body)
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid JSON: %v (%s)", err, body)
	}
	if payload["status"] != "not_ready" {
		t.Fatalf("unexpected status: %v", payload)
	}
	srv.Close()
}
