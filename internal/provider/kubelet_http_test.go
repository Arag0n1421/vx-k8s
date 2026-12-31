package provider

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	corev1 "k8s.io/api/core/v1"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

func writeSelfSignedCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath = filepath.Join(dir, "tls.crt")
	keyPath = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func newTestTLSClient(t *testing.T, certPath string, timeout time.Duration) *http.Client {
	t.Helper()
	pemBytes, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("read test cert %s: %v", certPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatalf("append test cert %s to pool failed", certPath)
	}
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			},
		},
		Timeout: timeout,
	}
}

func TestKubeletHTTPRoutesStreamingLogsStatsAndTLS(t *testing.T) {
	srv := mockvirtax.NewBufconnServer()
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	srv.SetExecHandler(func(_ context.Context, mc *clusterpb.Placed, _ *insidepb.ExecStart, stdin []byte) ([]byte, []byte, int32, error) {
		return append([]byte("echo:"), stdin...), []byte("warn:ok"), 0, nil
	})

	p, err := New(Config{
		Client:       client,
		NodeName:     "virtax-http",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	certFile, keyFile := writeSelfSignedCert(t)
	bound, errCh, err := p.StartKubeletServer(ctx, KubeletServerConfig{
		Addr:     "127.0.0.1:0",
		CertFile: certFile,
		KeyFile:  keyFile,
		Debug:    true,
	})
	if err != nil {
		t.Fatalf("StartKubeletServer failed: %v", err)
	}
	defer func() {
		cancel()
		<-errCh
	}()

	// DaemonEndpointPort updates to actual bound port.
	nodeObj := &corev1.Node{}
	if err := p.ConfigureNode(ctx, nodeObj); err != nil {
		t.Fatal(err)
	}
	if nodeObj.Status.DaemonEndpoints.KubeletEndpoint.Port <= 0 {
		t.Fatalf("expected positive DaemonEndpointPort, got %d", nodeObj.Status.DaemonEndpoints.KubeletEndpoint.Port)
	}

	pod1 := newTestPod("default", "web-0", "ghcr.io/demo/web:v1", nil)
	pod2 := newTestPod("default", "idle-0", "ghcr.io/demo/web:v1", nil)
	if err := p.CreatePod(ctx, pod1); err != nil {
		t.Fatal(err)
	}
	if err := p.CreatePod(ctx, pod2); err != nil {
		t.Fatal(err)
	}
	got1, _ := p.GetPod(ctx, "default", "web-0")
	got2, _ := p.GetPod(ctx, "default", "idle-0")
	m1 := got1.Labels[LabelMachineID]
	m2 := got2.Labels[LabelMachineID]
	srv.AppendMachineLog(m1, insidepb.Line_STREAM_OUTPUT, "line-one")
	srv.AppendMachineLog(m1, insidepb.Line_STREAM_OUTPUT, "line-two")

	// Hibernate pod2 to verify stats report 0 active usage for hibernated VMs.
	if _, err := client.HibernateAndWait(ctx, m2, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	hc := newTestTLSClient(t, certFile, 5*time.Second)
	baseURL := "https://" + bound

	// 1. /runningpods/
	resp, err := hc.Get(baseURL + "/runningpods/")
	if err != nil {
		t.Fatal(err)
	}
	var podList corev1.PodList
	if err := json.NewDecoder(resp.Body).Decode(&podList); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(podList.Items) != 2 {
		t.Fatalf("/runningpods/ status=%d len=%d, want 200 and 2", resp.StatusCode, len(podList.Items))
	}

	// 2. /containerLogs (follow=false streaming via io.Pipe)
	resp, err = hc.Get(baseURL + "/containerLogs/default/web-0/app?tailLines=2")
	if err != nil {
		t.Fatal(err)
	}
	logBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(logBody), "line-one") || !strings.Contains(string(logBody), "line-two") {
		t.Fatalf("/containerLogs status=%d body=%q", resp.StatusCode, string(logBody))
	}

	// 3. /containerLogs (follow=true live streaming + cancel on close)
	followCtx, followCancel := context.WithCancel(ctx)
	req, _ := http.NewRequestWithContext(followCtx, http.MethodGet, baseURL+"/containerLogs/default/web-0/app?follow=true", nil)
	resp, err = hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(30 * time.Millisecond)
		srv.AppendMachineLog(m1, insidepb.Line_STREAM_OUTPUT, "line-three-live")
	}()
	var liveBuf strings.Builder
	buf := make([]byte, 256)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(liveBuf.String(), "line-three-live") {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			liveBuf.Write(buf[:n])
		}
		if rErr != nil {
			break
		}
	}
	followCancel()
	_ = resp.Body.Close()
	if !strings.Contains(liveBuf.String(), "line-three-live") {
		t.Fatalf("expected live follow log line, got %q", liveBuf.String())
	}

	// 4. /stats/summary
	resp, err = hc.Get(baseURL + "/stats/summary")
	if err != nil {
		t.Fatal(err)
	}
	var summary statsv1alpha1.Summary
	if err := json.NewDecoder(resp.Body).Decode(&summary); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || summary.Node.NodeName != "virtax-http" || len(summary.Pods) != 2 {
		t.Fatalf("/stats/summary status=%d node=%q pods=%d", resp.StatusCode, summary.Node.NodeName, len(summary.Pods))
	}
	for _, ps := range summary.Pods {
		if ps.PodRef.Name == "idle-0" && (ps.Memory == nil || ps.Memory.WorkingSetBytes == nil || *ps.Memory.WorkingSetBytes != 0) {
			t.Fatalf("hibernated pod idle-0 should report 0 workingSetBytes, got %+v", ps.Memory)
		}
		if ps.PodRef.Name == "web-0" && (ps.Memory == nil || ps.Memory.WorkingSetBytes == nil || *ps.Memory.WorkingSetBytes == 0) {
			t.Fatalf("running pod web-0 should report non-zero workingSetBytes, got %+v", ps.Memory)
		}
	}

	// 5. Direct ExecStream bidirectional streaming check.
	var stdout, stderr bytes.Buffer
	res, err := client.ExecStream(ctx, m1, []string{"cat"}, virtax.ExecOptions{}, bytes.NewBufferString("streamed"), &stdout, &stderr)
	if err != nil {
		t.Fatalf("ExecStream failed: %v", err)
	}
	if res.ExitCode != 0 || stdout.String() != "echo:streamed" || stderr.String() != "warn:ok" {
		t.Fatalf("unexpected ExecStream result: code=%d stdout=%q stderr=%q", res.ExitCode, stdout.String(), stderr.String())
	}
}
