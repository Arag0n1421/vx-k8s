package provider

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"time"

	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	"github.com/Arag0n1421/vx-k8s/internal/cowstats"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus collectors owned by a Provider instance.
// Registering into a dedicated prometheus.Registry prevents global collisions
// across parallel unit tests.
type Metrics struct {
	Registry *prometheus.Registry

	PodBootSeconds        *prometheus.HistogramVec
	PointCloneSeconds     prometheus.Histogram
	LiveMovePauseSeconds  prometheus.Histogram
	HibernatedPods        prometheus.Gauge
	ActivePods            prometheus.Gauge
	PointCacheHits        prometheus.Counter
	PointCacheMisses      prometheus.Counter
	PointCacheFlattens    prometheus.Counter
	EventStreamReconnects prometheus.Counter
	CoWSharedBytes        prometheus.Gauge
	CoWPrivateDirtyBytes  prometheus.Gauge
	CoWDedupRatio         prometheus.Gauge
	CoWPutAwayBytes       prometheus.Gauge
}

// NewMetrics allocates and registers all vx_k8s_* Prometheus metrics.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := &Metrics{
		Registry: reg,
		PodBootSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "vx_k8s",
			Name:      "pod_boot_seconds",
			Help:      "Time taken to boot or clone a Virtax microVM for a Kubernetes pod.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1, 2, 5, 10},
		}, []string{"mode"}),
		PointCloneSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "vx_k8s",
			Name:      "point_clone_seconds",
			Help:      "Duration of sub-second microVM creation from a pinned Virtax Point.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2},
		}),
		LiveMovePauseSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "vx_k8s",
			Name:      "live_move_pause_seconds",
			Help:      "Reported switch-over pause (HeldStill) duration during Virtax live migration.",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.02, 0.03, 0.05, 0.1, 0.25, 0.5, 1},
		}),
		HibernatedPods: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "hibernated_pods",
			Help:      "Number of Virtax-backed pods currently in hibernated state.",
		}),
		ActivePods: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "active_pods",
			Help:      "Number of Virtax-backed pods currently active (running).",
		}),
		PointCacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_k8s",
			Name:      "point_cache_hits_total",
			Help:      "Total warm-Point cache hits avoiding cold OCI boots.",
		}),
		PointCacheMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_k8s",
			Name:      "point_cache_misses_total",
			Help:      "Total warm-Point cache misses triggering cold capture.",
		}),
		PointCacheFlattens: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_k8s",
			Name:      "point_cache_flattens_total",
			Help:      "Total automatic CoW layer-depth flatten operations.",
		}),
		EventStreamReconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_k8s",
			Name:      "event_stream_reconnects_total",
			Help:      "Total reconnect attempts on the Virtax Cluster.Events watch stream.",
		}),
		CoWSharedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "cow_shared_bytes",
			Help:      "Shared Copy-on-Write parent memory bytes held once across cloned microVMs.",
		}),
		CoWPrivateDirtyBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "cow_private_dirty_bytes",
			Help:      "Private dirty memory bytes held in own layers across microVM regions.",
		}),
		CoWDedupRatio: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "cow_dedup_ratio",
			Help:      "Ratio of total logical guest VRAM to unique physical RAM held by Virtax host module.",
		}),
		CoWPutAwayBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_k8s",
			Name:      "cow_put_away_bytes",
			Help:      "Memory bytes currently put away (paged out) by the Virtax host module.",
		}),
	}

	reg.MustRegister(
		m.PodBootSeconds,
		m.PointCloneSeconds,
		m.LiveMovePauseSeconds,
		m.HibernatedPods,
		m.ActivePods,
		m.PointCacheHits,
		m.PointCacheMisses,
		m.PointCacheFlattens,
		m.EventStreamReconnects,
		m.CoWSharedBytes,
		m.CoWPrivateDirtyBytes,
		m.CoWDedupRatio,
		m.CoWPutAwayBytes,
	)
	return m
}

// SetCoWStats updates the four vx_k8s_cow_* gauges from a parsed cowstats.Summary.
func (m *Metrics) SetCoWStats(s cowstats.Summary) {
	m.CoWSharedBytes.Set(float64(s.SharedCoWBytes))
	m.CoWPrivateDirtyBytes.Set(float64(s.PrivateDirtyBytes))
	m.CoWDedupRatio.Set(s.DedupRatio)
	m.CoWPutAwayBytes.Set(float64(s.PutAwayBytes))
}

// SetCoWStats updates the provider's vx_k8s_cow_* Prometheus gauges.
func (p *Provider) SetCoWStats(s cowstats.Summary) {
	p.metrics.SetCoWStats(s)
}

// HTTPHandler returns an http.Handler serving /metrics, /healthz, and /readyz.
func (p *Provider) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(p.metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		w.Header().Set("Content-Type", "application/json")
		ver, err := p.client.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{})
		if err != nil {
			p.logger.Warn("readiness check failed", slog.Any("error", err))
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status": "not_ready",
				"error":  "virtax control plane unreachable",
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ready",
			"build":  ver.GetBuild(),
			"rules":  ver.GetRules(),
		})
	})
	return mux
}

// StartMetricsServer binds addr and serves /metrics, /healthz, and /readyz
// until ctx is canceled. It returns the bound listener address immediately
// once listening so callers passing ":0" can inspect the chosen port.
func (p *Provider) StartMetricsServer(ctx context.Context, addr string) (string, <-chan error, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{
		Handler:           p.HTTPHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1 MiB
	}
	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		if serveErr := srv.Serve(lis); serveErr != nil && serveErr != http.ErrServerClosed {
			errCh <- serveErr
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	return lis.Addr().String(), errCh, nil
}
