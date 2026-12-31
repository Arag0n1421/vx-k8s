package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/internal/provider"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type latencyHistogram struct {
	Count int     `json:"count"`
	P50Ms float64 `json:"p50Ms"`
	P90Ms float64 `json:"p90Ms"`
	P99Ms float64 `json:"p99Ms"`
	MaxMs float64 `json:"maxMs"`
}

func computeHistogram(samples []float64) latencyHistogram {
	if len(samples) == 0 {
		return latencyHistogram{}
	}
	cp := make([]float64, len(samples))
	copy(cp, samples)
	sort.Float64s(cp)
	return latencyHistogram{
		Count: len(cp),
		P50Ms: round2(percentile(cp, 0.50)),
		P90Ms: round2(percentile(cp, 0.90)),
		P99Ms: round2(percentile(cp, 0.99)),
		MaxMs: round2(cp[len(cp)-1]),
	}
}

type benchmarkReport struct {
	Mode                string           `json:"mode"`
	Target              string           `json:"target,omitempty"`
	ScaleFactor         float64          `json:"scaleFactor,omitempty"`
	Disclaimer          string           `json:"disclaimer"`
	Pods                int              `json:"pods"`
	Templates           int              `json:"templates"`
	Workers             int              `json:"workers"`
	WarmCaptures        int64            `json:"warmCaptures"`
	CloneCount          int              `json:"cloneCount"`
	CloneHitRatePct     float64          `json:"cloneHitRatePct"`
	SpeedupVsColdP50    float64          `json:"speedupVsColdP50"`
	ColdBoot            latencyHistogram `json:"coldBoot"`
	WarmCapture         latencyHistogram `json:"warmCapture"`
	WarmClone           latencyHistogram `json:"warmClone"`
	Hibernate           latencyHistogram `json:"hibernate"`
	Wake                latencyHistogram `json:"wake"`
	WakeMechanism       string           `json:"wakeMechanism"`
	LiveMoveSupported   bool             `json:"liveMoveSupported"`
	LiveMoveSkipReason  string           `json:"liveMoveSkipReason,omitempty"`
	LiveMoveTotal       latencyHistogram `json:"liveMoveTotal,omitempty"`
	LiveMovePause       latencyHistogram `json:"liveMovePause,omitempty"`
	TotalElapsedMs      float64          `json:"totalElapsedMs"`
	UpstreamReferenceMs map[string]int   `json:"upstreamReferenceVirtaxMs"`
}

func runBenchmark(args []string) {
	fs := flag.NewFlagSet("benchmark", flag.ExitOnError)
	pods := fs.Int("pods", 50, "Total pods across all templates (must be >= templates)")
	templates := fs.Int("templates", 5, "Number of distinct warm-Point templates")
	asJSON := fs.Bool("json", false, "Emit machine-readable JSON output")
	asMarkdown := fs.Bool("markdown", false, "Emit copy-paste-ready Markdown tables for README.md")
	target := fs.String("target", "", "Live Virtax control-plane gRPC address (omit for SIMULATED mockvirtax)")
	scale := fs.Float64("scale", 0.25, "Latency scale factor applied to ProfileBareMetal in SIMULATED mode")
	insecure := fs.Bool("insecure", false, "Allow plaintext gRPC when using --target (intra-cluster only)")
	caCert := fs.String("virtax-ca-cert", os.Getenv("VIRTAX_CA_CERT"), "Path to Virtax cluster CA PEM for --target (e.g. .virtax-state/ca.pem)")
	clientCert := fs.String("virtax-client-cert", os.Getenv("VIRTAX_CLIENT_CERT"), "Optional mTLS client certificate PEM path for --target")
	clientKey := fs.String("virtax-client-key", os.Getenv("VIRTAX_CLIENT_KEY"), "Optional mTLS client private key PEM path for --target")
	tlsServerName := fs.String("virtax-tls-server-name", os.Getenv("VIRTAX_TLS_SERVER_NAME"), "Optional TLS SNI server name override when dialing --target by IP")
	tokenEnv := fs.String("token-env", "VIRTAX_TOKEN", "Env var holding bearer token for --target")
	tokenFile := fs.String("virtax-token-file", "", "Path to projected secret file holding bearer token for --target")
	liveImage := fs.String("image", envOrDefault("VX_BENCH_IMAGE", "docker.io/library/alpine:3.20"), "Pullable OCI image used in LIVE --target mode")
	networkID := fs.String("network-id", os.Getenv("VX_NETWORK_ID"), "Optional Virtax network ID attached to benchmark pods in LIVE mode")
	enableGuestSvc := fs.Bool("enable-guest-service", false, "Attach vx-k8s-guest service in LIVE mode (requires image with guest binary installed)")
	exposeHostSuffix := fs.String("expose-host-suffix", "", "Optional Host ingress domain suffix in LIVE mode (requires cluster ingress node)")
	_ = fs.Parse(args)

	if *templates < 1 {
		fatal("--templates must be >= 1")
	}
	if *pods < *templates {
		fatal("--pods (%d) must be >= --templates (%d)", *pods, *templates)
	}
	if *scale <= 0 {
		fatal("--scale must be > 0")
	}
	if *asJSON && *asMarkdown {
		fatal("choose at most one of --json or --markdown")
	}

	overallStart := time.Now()
	var (
		srv        *mockvirtax.Server
		client     *virtax.Client
		err        error
		mode       string
		disclaimer string
		wakeMech   string
		usedScale  float64
	)

	if strings.TrimSpace(*target) == "" {
		mode = "SIMULATED"
		usedScale = *scale
		disclaimer = fmt.Sprintf("SIMULATED mode via in-process mockvirtax (scale=%.2fx ProfileBareMetal). Not bare-metal KVM data.", *scale)
		wakeMech = "Host ingress SimulateWakeOnRequest"
		srv = mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(*scale)))
		defer srv.Close()
		client, err = srv.Client()
		if err != nil {
			fatal("connect mockvirtax: %v", err)
		}
	} else {
		mode = "LIVE"
		disclaimer = "LIVE mode measured directly against Virtax control-plane gRPC target on x86-64 Linux 6.17+ (GCC-built kernel)."
		wakeMech = "control-plane WakeAndWait"
		opts := make([]virtax.Option, 0, 3)
		if *insecure {
			opts = append(opts, virtax.WithInsecure())
		} else {
			tlsCfg, tlsErr := virtax.LoadTLSConfig(*caCert, *clientCert, *clientKey, *tlsServerName)
			if tlsErr != nil {
				fatal("load virtax TLS config: %v", tlsErr)
			}
			if tlsCfg != nil {
				opts = append(opts, virtax.WithTLSConfig(tlsCfg))
			}
		}
		tok, tokErr := virtax.LoadToken(*tokenEnv, *tokenFile)
		if tokErr != nil {
			fatal("load virtax token: %v", tokErr)
		}
		if tok != "" {
			opts = append(opts, virtax.WithToken(tok))
		}
		client, err = virtax.New(strings.TrimSpace(*target), opts...)
		if err != nil {
			fatal("connect live virtax target %q: %v", *target, err)
		}
	}
	defer client.Close()

	prov, err := provider.New(provider.Config{
		Client:              client,
		Zone:                "bench-x86-64",
		DefaultNetworkID:    strings.TrimSpace(*networkID),
		DisableGuestService: mode == "LIVE" && !*enableGuestSvc,
		PollInterval:        5 * time.Millisecond,
	})
	if err != nil {
		fatal("init provider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Discover worker nodes (needed to decide whether live-move can run).
	workerNames := discoverWorkers(ctx, client)

	runID := time.Now().UnixNano() % 1_000_000
	ns := "vx-bench"
	var createdPods []*corev1.Pod
	var createdMu sync.Mutex
	trackPod := func(pod *corev1.Pod) {
		createdMu.Lock()
		createdPods = append(createdPods, pod)
		createdMu.Unlock()
	}
	defer func() {
		cleanupCtx, cCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cCancel()
		var wg sync.WaitGroup
		for _, pod := range createdPods {
			wg.Add(1)
			go func(p *corev1.Pod) {
				defer wg.Done()
				_ = prov.DeletePod(cleanupCtx, p)
			}(pod)
		}
		wg.Wait()
	}()

	// 1. Cold OCI boot baseline (run 3 sequential cold samples when affordable, else 1).
	coldSamples := 3
	if mode == "LIVE" {
		coldSamples = 1
	}
	coldLat := make([]float64, 0, coldSamples)
	for i := 0; i < coldSamples; i++ {
		var coldPod *corev1.Pod
		if mode == "LIVE" {
			coldPod = makeBenchPod(
				ns,
				fmt.Sprintf("cold-%d-%d", runID, i),
				strings.TrimSpace(*liveImage),
				[]string{"/bin/sh", "-c", "sleep 3600"},
				map[string]string{"VX_BENCH_COLD": fmt.Sprintf("%d-%d", runID, i)},
				nil,
			)
		} else {
			coldPod = makePod(ns, fmt.Sprintf("cold-%d-%d", runID, i), fmt.Sprintf("ghcr.io/virtax/bench-cold-%d:v1", i), nil)
		}
		t0 := time.Now()
		if err := prov.CreatePod(ctx, coldPod); err != nil {
			fatal("cold boot %d: %v", i, err)
		}
		coldLat = append(coldLat, ms(time.Since(t0)))
		trackPod(coldPod)
	}

	// 2. Single-flight warm-Point capture: launch 1 leader per template concurrently.
	captureLat := make([]float64, *templates)
	leaderPods := make([]*corev1.Pod, *templates)
	leaderMachines := make([]string, *templates)
	leaderHosts := make([]string, *templates)
	var capWG sync.WaitGroup
	var capErr atomic.Value
	for tpl := 0; tpl < *templates; tpl++ {
		capWG.Add(1)
		go func(idx int) {
			defer capWG.Done()
			ann := map[string]string{
				annotations.CheckpointOnReady: "true",
				annotations.HibernateAfter:    "30s",
			}
			var host string
			if mode == "SIMULATED" {
				host = fmt.Sprintf("bench-%d-t%d.virtax.dev", runID, idx)
				ann[annotations.ExposeHost] = host
			} else if sfx := strings.Trim(strings.TrimSpace(*exposeHostSuffix), "."); sfx != "" {
				host = fmt.Sprintf("bench-%d-t%d.%s", runID, idx, sfx)
				ann[annotations.ExposeHost] = host
			}

			var pod *corev1.Pod
			if mode == "LIVE" {
				pod = makeBenchPod(
					ns,
					fmt.Sprintf("tpl-%d-%d-leader", runID, idx),
					strings.TrimSpace(*liveImage),
					[]string{"/bin/sh", "-c", "sleep 3600"},
					map[string]string{"VX_BENCH_TPL": fmt.Sprintf("%d-%d", runID, idx)},
					ann,
				)
			} else {
				pod = makePod(ns, fmt.Sprintf("tpl-%d-%d-leader", runID, idx), fmt.Sprintf("ghcr.io/virtax/bench-tpl-%d-%d:v1", runID, idx), ann)
			}
			t0 := time.Now()
			if err := prov.CreatePod(ctx, pod); err != nil {
				capErr.CompareAndSwap(nil, err)
				return
			}
			captureLat[idx] = ms(time.Since(t0))
			got, _ := prov.GetPod(ctx, ns, pod.Name)
			leaderPods[idx] = pod
			leaderHosts[idx] = host
			if got != nil {
				leaderMachines[idx] = got.Labels[provider.LabelMachineID]
			}
			trackPod(pod)
		}(tpl)
	}
	capWG.Wait()
	if v := capErr.Load(); v != nil {
		fatal("warm-Point capture: %v", v.(error))
	}

	// 3. Warm-Point clone fan-out: (pods - templates) concurrent clones.
	cloneTotal := *pods - *templates
	cloneLat := make([]float64, 0, cloneTotal)
	var cloneMu sync.Mutex
	var cloneWG sync.WaitGroup
	var cloneErr atomic.Value
	var cloneBootHits atomic.Int64
	for i := 0; i < cloneTotal; i++ {
		cloneWG.Add(1)
		go func(idx int) {
			defer cloneWG.Done()
			tpl := idx % *templates
			cloneAnn := map[string]string{
				annotations.CheckpointOnReady: "true",
			}
			var pod *corev1.Pod
			if mode == "LIVE" {
				pod = makeBenchPod(
					ns,
					fmt.Sprintf("tpl-%d-%d-clone-%03d", runID, tpl, idx),
					strings.TrimSpace(*liveImage),
					[]string{"/bin/sh", "-c", "sleep 3600"},
					map[string]string{"VX_BENCH_TPL": fmt.Sprintf("%d-%d", runID, tpl)},
					cloneAnn,
				)
			} else {
				pod = makePod(ns, fmt.Sprintf("tpl-%d-%d-clone-%03d", runID, tpl, idx), fmt.Sprintf("ghcr.io/virtax/bench-tpl-%d-%d:v1", runID, tpl), cloneAnn)
			}
			t0 := time.Now()
			if err := prov.CreatePod(ctx, pod); err != nil {
				cloneErr.CompareAndSwap(nil, err)
				return
			}
			dt := ms(time.Since(t0))
			got, _ := prov.GetPod(ctx, ns, pod.Name)
			if got != nil && got.Labels[provider.LabelBootMode] == "point_clone" {
				cloneBootHits.Add(1)
			}
			cloneMu.Lock()
			cloneLat = append(cloneLat, dt)
			cloneMu.Unlock()
			trackPod(pod)
		}(i)
	}
	cloneWG.Wait()
	if v := cloneErr.Load(); v != nil {
		fatal("warm-Point clone fan-out: %v", v.(error))
	}

	// 4. Scale-to-zero hibernate & wake across each template leader.
	hibLat := make([]float64, 0, *templates)
	wakeLat := make([]float64, 0, *templates)
	for tpl := 0; tpl < *templates; tpl++ {
		mID := leaderMachines[tpl]
		if mID == "" {
			continue
		}
		h0 := time.Now()
		if _, err := client.HibernateAndWait(ctx, mID, 5*time.Millisecond); err != nil {
			fatal("hibernate template %d (%s): %v", tpl, mID, err)
		}
		hibLat = append(hibLat, ms(time.Since(h0)))

		w0 := time.Now()
		if srv != nil {
			if _, err := srv.SimulateWakeOnRequest(ctx, leaderHosts[tpl]); err != nil {
				fatal("wake-on-request template %d (%s): %v", tpl, leaderHosts[tpl], err)
			}
		} else {
			if _, err := client.WakeAndWait(ctx, mID, 5*time.Millisecond); err != nil {
				fatal("wake template %d (%s): %v", tpl, mID, err)
			}
		}
		wakeLat = append(wakeLat, ms(time.Since(w0)))
	}

	// 5. Live-move pause measurement when >= 2 workers are available.
	var (
		liveMoveSupported  bool
		liveMoveSkipReason string
		mvTotalLat         []float64
		mvPauseLat         []float64
	)
	if len(workerNames) >= 2 && len(leaderPods) > 0 && leaderPods[0] != nil {
		liveMoveSupported = true
		moves := *templates
		if moves > 5 {
			moves = 5
		}
		for tpl := 0; tpl < moves; tpl++ {
			pod := leaderPods[tpl]
			cur, _ := prov.GetPod(ctx, ns, pod.Name)
			if cur == nil {
				continue
			}
			fromNode := cur.Labels[provider.LabelWorkerNode]
			toNode := pickAlternateWorker(workerNames, fromNode)
			if toNode == "" {
				continue
			}
			mvPod := pod.DeepCopy()
			if mvPod.Annotations == nil {
				mvPod.Annotations = make(map[string]string)
			}
			mvPod.Annotations[annotations.LiveMove] = toNode
			t0 := time.Now()
			if err := prov.UpdatePod(ctx, mvPod); err != nil {
				fatal("live-move template %d (%s -> %s): %v", tpl, fromNode, toNode, err)
			}
			mvTotalLat = append(mvTotalLat, ms(time.Since(t0)))
			after, _ := prov.GetPod(ctx, ns, pod.Name)
			var pauseMs int64
			if after != nil {
				_, _ = fmt.Sscanf(after.Annotations[annotations.LastMovePauseMs], "%d", &pauseMs)
			}
			mvPauseLat = append(mvPauseLat, float64(pauseMs))
		}
	} else {
		liveMoveSkipReason = fmt.Sprintf("requires >= 2 serving worker nodes (found %d)", len(workerNames))
	}

	coldHist := computeHistogram(coldLat)
	capHist := computeHistogram(captureLat)
	cloneHist := computeHistogram(cloneLat)
	hibHist := computeHistogram(hibLat)
	wakeHist := computeHistogram(wakeLat)
	mvTotalHist := computeHistogram(mvTotalLat)
	mvPauseHist := computeHistogram(mvPauseLat)

	var speedup float64
	if cloneHist.P50Ms > 0 {
		speedup = round2(coldHist.P50Ms / cloneHist.P50Ms)
	}
	cacheStats := prov.Cache().Stats()
	cloneHits := int(cloneBootHits.Load())
	hitRate := 0.0
	if *pods > 0 {
		hitRate = round2(100.0 * float64(cloneHits) / float64(*pods))
	}

	report := benchmarkReport{
		Mode:               mode,
		Target:             strings.TrimSpace(*target),
		ScaleFactor:        usedScale,
		Disclaimer:         disclaimer,
		Pods:               *pods,
		Templates:          *templates,
		Workers:            len(workerNames),
		WarmCaptures:       cacheStats.Captures,
		CloneCount:         cloneHits,
		CloneHitRatePct:    hitRate,
		SpeedupVsColdP50:   speedup,
		ColdBoot:           coldHist,
		WarmCapture:        capHist,
		WarmClone:          cloneHist,
		Hibernate:          hibHist,
		Wake:               wakeHist,
		WakeMechanism:      wakeMech,
		LiveMoveSupported:  liveMoveSupported,
		LiveMoveSkipReason: liveMoveSkipReason,
		LiveMoveTotal:      mvTotalHist,
		LiveMovePause:      mvPauseHist,
		TotalElapsedMs:     round2(ms(time.Since(overallStart))),
		UpstreamReferenceMs: map[string]int{
			"coldBootOCI":    685,
			"capturePoint":   118,
			"startFromPoint": 87,
			"cowDiskCopy":    52,
			"hibernate":      155,
			"wakePinned":     93,
			"liveMoveTotal":  124,
			"liveMovePause":  31,
		},
	}

	switch {
	case *asJSON:
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			fatal("encode benchmark JSON: %v", err)
		}
	case *asMarkdown:
		fmt.Print(formatBenchmarkMarkdown(report))
	default:
		fmt.Print(formatBenchmarkText(report))
	}
}

func formatBenchmarkText(r benchmarkReport) string {
	var b strings.Builder
	modeLine := fmt.Sprintf("MODE: %s", r.Mode)
	if r.ScaleFactor > 0 {
		modeLine += fmt.Sprintf(" (scale=%.2fx)", r.ScaleFactor)
	}
	if r.Target != "" {
		modeLine += fmt.Sprintf(" target=%s", r.Target)
	}
	fmt.Fprintf(&b, "vx-k8s benchmark — %s\n", modeLine)
	fmt.Fprintf(&b, "Pods: %d | Templates: %d | Warm captures: %d | Warm clones: %d (%.1f%%) | Workers: %d\n",
		r.Pods, r.Templates, r.WarmCaptures, r.CloneCount, r.CloneHitRatePct, r.Workers)
	fmt.Fprintf(&b, "%s\n", strings.Repeat("=", 86))

	w := tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "OPERATION\tCOUNT\tp50\tp90\tp99\tmax")
	fmt.Fprintf(w, "Cold OCI boot\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.ColdBoot.Count, r.ColdBoot.P50Ms, r.ColdBoot.P90Ms, r.ColdBoot.P99Ms, r.ColdBoot.MaxMs)
	fmt.Fprintf(w, "Warm-Point capture\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.WarmCapture.Count, r.WarmCapture.P50Ms, r.WarmCapture.P90Ms, r.WarmCapture.P99Ms, r.WarmCapture.MaxMs)
	fmt.Fprintf(w, "Warm-Point clone\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.WarmClone.Count, r.WarmClone.P50Ms, r.WarmClone.P90Ms, r.WarmClone.P99Ms, r.WarmClone.MaxMs)
	fmt.Fprintf(w, "Hibernate\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.Hibernate.Count, r.Hibernate.P50Ms, r.Hibernate.P90Ms, r.Hibernate.P99Ms, r.Hibernate.MaxMs)
	fmt.Fprintf(w, "Wake (%s)\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.WakeMechanism, r.Wake.Count, r.Wake.P50Ms, r.Wake.P90Ms, r.Wake.P99Ms, r.Wake.MaxMs)
	if r.LiveMoveSupported {
		fmt.Fprintf(w, "Live-move total\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.LiveMoveTotal.Count, r.LiveMoveTotal.P50Ms, r.LiveMoveTotal.P90Ms, r.LiveMoveTotal.P99Ms, r.LiveMoveTotal.MaxMs)
		fmt.Fprintf(w, "Live-move pause\t%d\t%.2f ms\t%.2f ms\t%.2f ms\t%.2f ms\n", r.LiveMovePause.Count, r.LiveMovePause.P50Ms, r.LiveMovePause.P90Ms, r.LiveMovePause.P99Ms, r.LiveMovePause.MaxMs)
	} else {
		fmt.Fprintf(w, "Live-move\tSKIPPED\t-\t-\t-\t%s\n", r.LiveMoveSkipReason)
	}
	_ = w.Flush()

	fmt.Fprintf(&b, "%s\n", strings.Repeat("-", 86))
	fmt.Fprintf(&b, "Speedup (cold_p50 / clone_p50): %.2fx | Total elapsed: %.2f ms\n", r.SpeedupVsColdP50, r.TotalElapsedMs)
	fmt.Fprintf(&b, "Note: %s\n", r.Disclaimer)
	fmt.Fprintf(&b, "Virtax upstream ref (docs.virtax.dev/internals/performance.md, NOT this run): cold=685ms capture=118ms start=87ms diskCopy=52ms hibernate=155ms wake=93ms move=124ms pause=31ms\n")
	return b.String()
}

func formatBenchmarkMarkdown(r benchmarkReport) string {
	var b strings.Builder
	modeTag := fmt.Sprintf("**`MODE: %s`**", r.Mode)
	if r.ScaleFactor > 0 {
		modeTag += fmt.Sprintf(" (`scale=%.2fx`)", r.ScaleFactor)
	}
	fmt.Fprintf(&b, "### `vx-k8s-ctl benchmark` — %s\n\n", modeTag)
	fmt.Fprintf(&b, "- **Pods:** `%d` across **`%d` templates** (`%d` warm captures, `%d` clones = `%.1f%%` hit rate)\n",
		r.Pods, r.Templates, r.WarmCaptures, r.CloneCount, r.CloneHitRatePct)
	fmt.Fprintf(&b, "- **Speedup (`cold_p50 / clone_p50`):** **`%.2fx`**\n", r.SpeedupVsColdP50)
	fmt.Fprintf(&b, "- **Total wall time:** `%.2f ms`\n\n", r.TotalElapsedMs)

	fmt.Fprintln(&b, "| Operation | Count | p50 | p90 | p99 | max |")
	fmt.Fprintln(&b, "|---|---:|---:|---:|---:|---:|")
	fmt.Fprintf(&b, "| Cold OCI boot baseline | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.ColdBoot.Count, r.ColdBoot.P50Ms, r.ColdBoot.P90Ms, r.ColdBoot.P99Ms, r.ColdBoot.MaxMs)
	fmt.Fprintf(&b, "| Single-flight warm-`Point` capture | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.WarmCapture.Count, r.WarmCapture.P50Ms, r.WarmCapture.P90Ms, r.WarmCapture.P99Ms, r.WarmCapture.MaxMs)
	fmt.Fprintf(&b, "| Warm-`Point` clone fan-out | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.WarmClone.Count, r.WarmClone.P50Ms, r.WarmClone.P90Ms, r.WarmClone.P99Ms, r.WarmClone.MaxMs)
	fmt.Fprintf(&b, "| Hibernate (scale-to-zero) | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.Hibernate.Count, r.Hibernate.P50Ms, r.Hibernate.P90Ms, r.Hibernate.P99Ms, r.Hibernate.MaxMs)
	fmt.Fprintf(&b, "| Wake (%s) | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.WakeMechanism, r.Wake.Count, r.Wake.P50Ms, r.Wake.P90Ms, r.Wake.P99Ms, r.Wake.MaxMs)
	if r.LiveMoveSupported {
		fmt.Fprintf(&b, "| Live-move total | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.LiveMoveTotal.Count, r.LiveMoveTotal.P50Ms, r.LiveMoveTotal.P90Ms, r.LiveMoveTotal.P99Ms, r.LiveMoveTotal.MaxMs)
		fmt.Fprintf(&b, "| Live-move pause (`HeldStill`) | %d | %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", r.LiveMovePause.Count, r.LiveMovePause.P50Ms, r.LiveMovePause.P90Ms, r.LiveMovePause.P99Ms, r.LiveMovePause.MaxMs)
	} else {
		fmt.Fprintf(&b, "| Live-move | 0 | — | — | — | skipped (%s) |\n", r.LiveMoveSkipReason)
	}

	fmt.Fprintf(&b, "\n> **%s**\n\n", r.Disclaimer)
	fmt.Fprintln(&b, "#### Virtax Upstream Reference (`docs.virtax.dev/internals/performance.md`, separate from run above)")
	fmt.Fprintln(&b, "")
	fmt.Fprintln(&b, "| Operation | Upstream Reference |")
	fmt.Fprintln(&b, "|---|---:|")
	fmt.Fprintf(&b, "| OCI cold boot | %d ms |\n", r.UpstreamReferenceMs["coldBootOCI"])
	fmt.Fprintf(&b, "| Capture warm `Point` | %d ms |\n", r.UpstreamReferenceMs["capturePoint"])
	fmt.Fprintf(&b, "| Start from `Point` (+CoW disk copy) | %d ms (+%d ms) |\n", r.UpstreamReferenceMs["startFromPoint"], r.UpstreamReferenceMs["cowDiskCopy"])
	fmt.Fprintf(&b, "| Hibernate / wake pinned (2 GiB) | %d ms / %d ms |\n", r.UpstreamReferenceMs["hibernate"], r.UpstreamReferenceMs["wakePinned"])
	fmt.Fprintf(&b, "| Live-move total / pause (p50 load) | %d ms / %d ms |\n", r.UpstreamReferenceMs["liveMoveTotal"], r.UpstreamReferenceMs["liveMovePause"])
	fmt.Fprintln(&b, "")
	fmt.Fprintln(&b, "*Target production hardware: `x86-64 Linux 6.17+ (GCC-built kernel)` ONLY.*")
	return b.String()
}

func discoverWorkers(ctx context.Context, client *virtax.Client) []string {
	ans, err := client.Cluster.Nodes(ctx, &clustercontrolpb.NodesRequest{})
	if err != nil {
		return nil
	}
	var names []string
	for _, m := range ans.GetMembers() {
		if m.GetMembership() != clusterpb.Membership_MEMBERSHIP_SERVING || m.GetHealth() != clusterpb.Health_HEALTH_ALIVE {
			continue
		}
		if w := m.GetNode().GetWorker(); w != nil && w.GetName() != "" {
			names = append(names, w.GetName())
		}
	}
	sort.Strings(names)
	return names
}

func pickAlternateWorker(workers []string, current string) string {
	for _, w := range workers {
		if w != current {
			return w
		}
	}
	return ""
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func makeBenchPod(ns, name, image string, command []string, envMap map[string]string, ann map[string]string) *corev1.Pod {
	var envVars []corev1.EnvVar
	if len(envMap) > 0 {
		keys := make([]string, 0, len(envMap))
		for k := range envMap {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			envVars = append(envVars, corev1.EnvVar{Name: k, Value: envMap[k]})
		}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   ns,
			Name:        name,
			Annotations: ann,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:    "app",
					Image:   image,
					Command: command,
					Env:     envVars,
					Ports:   []corev1.ContainerPort{{ContainerPort: 8080}},
				},
			},
		},
	}
}
