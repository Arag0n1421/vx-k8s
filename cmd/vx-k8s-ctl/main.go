package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	"github.com/Arag0n1421/vx-k8s/internal/provider"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

var version = "v0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}
	switch os.Args[1] {
	case "demo":
		runDemo(os.Args[2:])
	case "benchmark":
		runBenchmark(os.Args[2:])
	case "verify-host":
		runVerifyHost(os.Args[2:])
	case "inspect-annotations":
		runInspectAnnotations(os.Args[2:])
	case "version":
		fmt.Printf("vx-k8s-ctl %s\n", version)
	case "-h", "--help", "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`vx-k8s-ctl — Virtax Kubernetes control & verification CLI

Usage:
  vx-k8s-ctl demo [--scale 0.25] [--replicas 10] [--json]
  vx-k8s-ctl benchmark --pods 50 --templates 5 [--json] [--markdown] [--target ADDR] [--virtax-ca-cert PATH] [--image IMG]
  vx-k8s-ctl verify-host [--json]
  vx-k8s-ctl inspect-annotations <pod.yaml|pod.json> [...]
  vx-k8s-ctl version`)
}

type demoReport struct {
	Mode                string         `json:"mode"`
	ScaleFactor         float64        `json:"scaleFactor"`
	Disclaimer          string         `json:"disclaimer"`
	ColdBootMs          float64        `json:"coldBootMs"`
	BurstReplicas       int            `json:"burstReplicas"`
	BurstCaptures       int64          `json:"burstCaptures"`
	BurstTotalMs        float64        `json:"burstTotalMs"`
	BurstWaitP50Ms      float64        `json:"burstWaitP50Ms"`
	BurstWaitP95Ms      float64        `json:"burstWaitP95Ms"`
	BurstCloneLatencies []float64      `json:"burstCloneLatenciesMs"`
	CloneP50Ms          float64        `json:"cloneP50Ms"`
	CloneP95Ms          float64        `json:"cloneP95Ms"`
	CloneP99Ms          float64        `json:"cloneP99Ms"`
	HibernateMs         float64        `json:"hibernateMs"`
	WakeOnRequestMs     float64        `json:"wakeOnRequestMs"`
	LiveMoveFrom        string         `json:"liveMoveFrom"`
	LiveMoveTo          string         `json:"liveMoveTo"`
	LiveMoveTotalMs     float64        `json:"liveMoveTotalMs"`
	LiveMovePauseMs     int64          `json:"liveMovePauseMs"`
	TotalElapsedMs      float64        `json:"totalElapsedMs"`
	RefBareMetalMs      map[string]int `json:"referenceBareMetalDocsMs"`
}

func runDemo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	scale := fs.Float64("scale", 0.25, "Scale factor applied to mockvirtax ProfileBareMetal")
	replicas := fs.Int("replicas", 10, "Number of concurrent replicas for Stage 2 warm-Point burst")
	asJSON := fs.Bool("json", false, "Emit machine-readable JSON report")
	_ = fs.Parse(args)

	if *replicas < 2 {
		*replicas = 2
	}
	if *scale <= 0 {
		*scale = 0.25
	}

	overallStart := time.Now()
	profile := mockvirtax.ProfileBareMetal.Scale(*scale)
	srv := mockvirtax.NewBufconnServer(mockvirtax.WithLatencyProfile(profile))
	defer srv.Close()

	client, err := srv.Client()
	if err != nil {
		fatal("connect mockvirtax: %v", err)
	}
	defer client.Close()

	prov, err := provider.New(provider.Config{
		Client:       client,
		Zone:         "demo-x86-64",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		fatal("init provider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stage 1: Cold OCI Boot baseline
	coldStart := time.Now()
	coldPod := makePod("demo", "cold-baseline", "ghcr.io/virtax/demo-api:v1", nil)
	if err := prov.CreatePod(ctx, coldPod); err != nil {
		fatal("stage 1 cold boot: %v", err)
	}
	coldMs := ms(time.Since(coldStart))

	// Stage 2a: Single-flight cold burst (1 leader capture + N-1 coalesced waiters)
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		waitTimes  []float64
		burstErr   error
		burstStart = time.Now()
	)
	for i := 0; i < *replicas; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			t0 := time.Now()
			pod := makePod("demo", fmt.Sprintf("burst-%02d", idx), "ghcr.io/virtax/burst-svc:v1", map[string]string{
				annotations.CheckpointOnReady: "true",
			})
			if err := prov.CreatePod(ctx, pod); err != nil {
				mu.Lock()
				if burstErr == nil {
					burstErr = err
				}
				mu.Unlock()
				return
			}
			dt := ms(time.Since(t0))
			got, _ := prov.GetPod(ctx, "demo", fmt.Sprintf("burst-%02d", idx))
			mu.Lock()
			if got != nil && got.Labels[provider.LabelBootMode] == "point_clone" {
				waitTimes = append(waitTimes, dt)
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	burstTotalMs := ms(time.Since(burstStart))
	if burstErr != nil {
		fatal("stage 2a burst: %v", burstErr)
	}
	sort.Float64s(waitTimes)

	// Stage 2b: Steady-state warm-Point clones (cache already warm & pinned)
	cloneTimes := make([]float64, 0, *replicas)
	for i := 0; i < *replicas; i++ {
		t0 := time.Now()
		pod := makePod("demo", fmt.Sprintf("warm-%02d", i), "ghcr.io/virtax/burst-svc:v1", map[string]string{
			annotations.CheckpointOnReady: "true",
		})
		if err := prov.CreatePod(ctx, pod); err != nil {
			fatal("stage 2b warm clone %d: %v", i, err)
		}
		cloneTimes = append(cloneTimes, ms(time.Since(t0)))
	}
	sort.Float64s(cloneTimes)
	cacheStats := prov.Cache().Stats()

	// Stage 3: Scale-to-zero Hibernate + Wake-on-Request
	s2zPod := makePod("demo", "scale-to-zero", "ghcr.io/virtax/serverless:v1", map[string]string{
		annotations.ExposeHost:     "api.demo.virtax.dev",
		annotations.HibernateAfter: "30s",
	})
	if err := prov.CreatePod(ctx, s2zPod); err != nil {
		fatal("stage 3 create: %v", err)
	}
	s2zCreated, _ := prov.GetPod(ctx, "demo", "scale-to-zero")
	s2zMachine := s2zCreated.Labels[provider.LabelMachineID]

	hibStart := time.Now()
	if _, err := client.HibernateAndWait(ctx, s2zMachine, 5*time.Millisecond); err != nil {
		fatal("stage 3 hibernate: %v", err)
	}
	hibMs := ms(time.Since(hibStart))

	wakeStart := time.Now()
	if _, err := srv.SimulateWakeOnRequest(ctx, "api.demo.virtax.dev"); err != nil {
		fatal("stage 3 wake-on-request: %v", err)
	}
	wakeMs := ms(time.Since(wakeStart))

	// Stage 4: Live-Move across worker-1 -> worker-2
	mvPod := makePod("demo", "live-move-demo", "ghcr.io/virtax/stateful:v1", nil)
	if err := prov.CreatePod(ctx, mvPod); err != nil {
		fatal("stage 4 create: %v", err)
	}
	mvCreated, _ := prov.GetPod(ctx, "demo", "live-move-demo")
	fromNode := mvCreated.Labels[provider.LabelWorkerNode]
	toNode := "worker-2"
	if fromNode == "worker-2" {
		toNode = "worker-1"
	}
	mvPod.Annotations = map[string]string{annotations.LiveMove: toNode}
	mvStart := time.Now()
	if err := prov.UpdatePod(ctx, mvPod); err != nil {
		fatal("stage 4 live-move: %v", err)
	}
	mvTotalMs := ms(time.Since(mvStart))
	mvAfter, _ := prov.GetPod(ctx, "demo", "live-move-demo")
	var pauseMs int64
	_, _ = fmt.Sscanf(mvAfter.Annotations[annotations.LastMovePauseMs], "%d", &pauseMs)

	report := demoReport{
		Mode:                "SIMULATED (in-process mockvirtax)",
		ScaleFactor:         *scale,
		Disclaimer:          "Simulated latency from scaled ProfileBareMetal; run benchmarks/run-bench.sh on x86-64 Linux 6.17+ (GCC) bare metal for real measurements.",
		ColdBootMs:          round2(coldMs),
		BurstReplicas:       *replicas,
		BurstCaptures:       cacheStats.Captures,
		BurstTotalMs:        round2(burstTotalMs),
		BurstWaitP50Ms:      round2(percentile(waitTimes, 0.50)),
		BurstWaitP95Ms:      round2(percentile(waitTimes, 0.95)),
		BurstCloneLatencies: roundSlice(cloneTimes),
		CloneP50Ms:          round2(percentile(cloneTimes, 0.50)),
		CloneP95Ms:          round2(percentile(cloneTimes, 0.95)),
		CloneP99Ms:          round2(percentile(cloneTimes, 0.99)),
		HibernateMs:         round2(hibMs),
		WakeOnRequestMs:     round2(wakeMs),
		LiveMoveFrom:        fromNode,
		LiveMoveTo:          mvAfter.Labels[provider.LabelWorkerNode],
		LiveMoveTotalMs:     round2(mvTotalMs),
		LiveMovePauseMs:     pauseMs,
		TotalElapsedMs:      round2(ms(time.Since(overallStart))),
		RefBareMetalMs: map[string]int{
			"coldBootOCI":    685,
			"capturePoint":   118,
			"startFromPoint": 87,
			"hibernate":      155,
			"wakePinned":     93,
			"liveMoveTotal":  124,
			"liveMovePause":  31,
		},
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
		return
	}

	fmt.Printf("vx-k8s demo — %s (scale=%.2fx)\n", report.Mode, report.ScaleFactor)
	fmt.Println(strings.Repeat("=", 76))
	w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "STAGE\tMETRIC\tSIMULATED\tREF BARE-METAL*")
	fmt.Fprintf(w, "1. Cold Boot\tOCI create+start\t%.2f ms\t685 ms\n", report.ColdBootMs)
	fmt.Fprintf(w, "2a. First Burst\t%d concurrent (captures=%d)\t%.2f ms total (wait p50=%.2f ms)\t1 capture + N-1 clones\n",
		report.BurstReplicas, report.BurstCaptures, report.BurstTotalMs, report.BurstWaitP50Ms)
	fmt.Fprintf(w, "2b. Warm Clone\t%d sequential cache hits\tp50=%.2f  p95=%.2f  p99=%.2f ms\t87 ms/clone (+52ms CoW disk)\n",
		report.BurstReplicas, report.CloneP50Ms, report.CloneP95Ms, report.CloneP99Ms)
	fmt.Fprintf(w, "3. Scale-to-Zero\tHibernate / Wake-on-Request\t%.2f ms / %.2f ms\t155 ms / 93 ms\n",
		report.HibernateMs, report.WakeOnRequestMs)
	fmt.Fprintf(w, "4. Live-Move\t%s -> %s (pause)\t%.2f ms total / %d ms pause\t124 ms / 31 ms\n",
		report.LiveMoveFrom, report.LiveMoveTo, report.LiveMoveTotalMs, report.LiveMovePauseMs)
	_ = w.Flush()
	fmt.Println(strings.Repeat("-", 76))
	fmt.Printf("Total demo wall time: %.2f ms | Target hardware: x86-64 Linux 6.17+ (GCC)\n", report.TotalElapsedMs)
	fmt.Println("* SIMULATED numbers scale Virtax docs.virtax.dev reference timings; not bare-metal.")
}

func runInspectAnnotations(args []string) {
	if len(args) < 1 {
		fatal("usage: vx-k8s-ctl inspect-annotations <pod-or-deployment.yaml|json> [...]")
	}
	var out []map[string]any
	for _, filePath := range args {
		rawBytes, err := os.ReadFile(filePath)
		if err != nil {
			fatal("read %s: %v", filePath, err)
		}
		docs := bytes.Split(rawBytes, []byte("\n---"))
		for _, doc := range docs {
			doc = bytes.TrimSpace(doc)
			if len(doc) == 0 {
				continue
			}
			var meta metav1.TypeMeta
			if err := yaml.Unmarshal(doc, &meta); err != nil {
				fatal("parse manifest %s: %v", filePath, err)
			}
			var (
				name       string
				ann        map[string]string
				containers []corev1.Container
			)
			switch meta.Kind {
			case "Deployment":
				var dep appsv1.Deployment
				if err := yaml.Unmarshal(doc, &dep); err != nil {
					fatal("parse Deployment %s: %v", filePath, err)
				}
				name = dep.Namespace + "/" + dep.Name
				ann = dep.Spec.Template.Annotations
				containers = dep.Spec.Template.Spec.Containers
			case "", "Pod":
				var pod corev1.Pod
				if err := yaml.Unmarshal(doc, &pod); err != nil {
					fatal("parse Pod %s: %v", filePath, err)
				}
				name = pod.Namespace + "/" + pod.Name
				ann = pod.Annotations
				containers = pod.Spec.Containers
			default:
				continue
			}
			spec, err := annotations.Parse(ann)
			if err != nil {
				fatal("validation failed for %s %s (%s): %v", meta.Kind, name, filePath, err)
			}
			var computedKey string
			if len(containers) > 0 {
				c := containers[0]
				env := map[string]string{}
				for _, e := range c.Env {
					if e.ValueFrom == nil {
						env[e.Name] = e.Value
					}
				}
				var cpus uint32 = 1
				if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok && q.Value() > 0 {
					cpus = uint32(q.Value())
				}
				var mem uint64 = 512 << 20
				if q, ok := c.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
					mem = uint64(q.Value())
				}
				computedKey = annotations.ComputeTemplateKey(annotations.TemplateInput{
					Image:       c.Image,
					Command:     c.Command,
					Args:        c.Args,
					Env:         env,
					WorkingDir:  c.WorkingDir,
					CPUs:        cpus,
					MemoryBytes: mem,
				})
			}
			out = append(out, map[string]any{
				"file":                filePath,
				"kind":                meta.Kind,
				"object":              name,
				"valid":               true,
				"spec":                spec,
				"computedTemplateKey": computedKey,
			})
		}
	}
	if len(out) == 0 {
		fatal("no Pod or Deployment document found in %s", strings.Join(args, ", "))
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if len(out) == 1 {
		_ = enc.Encode(out[0])
	} else {
		_ = enc.Encode(out)
	}
}

func makePod(ns, name, image string, ann map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   ns,
			Name:        name,
			Annotations: ann,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "app", Image: image, Ports: []corev1.ContainerPort{{ContainerPort: 8080}}},
			},
		},
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }
func round2(v float64) float64   { return math.Round(v*100) / 100 }
func roundSlice(in []float64) []float64 {
	out := make([]float64, len(in))
	for i, v := range in {
		out[i] = round2(v)
	}
	return out
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}
