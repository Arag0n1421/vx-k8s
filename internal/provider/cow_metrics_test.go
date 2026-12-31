package provider_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Arag0n1421/vx-k8s/internal/cowstats"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/internal/provider"
)

func TestProviderCoWMetricsExported(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileInstant))
	defer srv.Close()
	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	prov, err := provider.New(provider.Config{
		Client:   client,
		NodeName: "cow-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	prov.SetCoWStats(cowstats.Summary{
		SharedCoWBytes:    500 << 20,
		PrivateDirtyBytes: 100 << 20,
		PutAwayBytes:      40 << 20,
		DedupRatio:        17.066667,
	})

	rec := httptest.NewRecorder()
	prov.HTTPHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", rec.Code)
	}
	bodyBytes, _ := io.ReadAll(rec.Body)
	body := string(bodyBytes)
	for _, want := range []string{
		"vx_k8s_cow_shared_bytes 5.24288e+08",
		"vx_k8s_cow_private_dirty_bytes 1.048576e+08",
		"vx_k8s_cow_put_away_bytes 4.194304e+07",
		"vx_k8s_cow_dedup_ratio 17.066667",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing expected metric line %q in /metrics output", want)
		}
	}
}
