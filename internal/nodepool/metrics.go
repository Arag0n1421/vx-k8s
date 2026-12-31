package nodepool

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus collectors owned by an Autoscaler instance.
// Registering into a dedicated prometheus.Registry prevents global collisions
// across parallel unit tests.
type Metrics struct {
	Registry *prometheus.Registry

	WorkersRunning     prometheus.Gauge
	WorkersHibernated  prometheus.Gauge
	SeedCapturesTotal  prometheus.Counter
	FlattensTotal      prometheus.Counter
	DrainsTotal        prometheus.Counter
	DrainFailuresTotal prometheus.Counter
}

// NewMetrics allocates and registers all vx_nodepool_* Prometheus metrics.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := &Metrics{
		Registry: reg,
		WorkersRunning: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_nodepool",
			Name:      "workers_running",
			Help:      "Number of managed k3s worker microVMs currently running.",
		}),
		WorkersHibernated: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "vx_nodepool",
			Name:      "workers_hibernated",
			Help:      "Number of managed k3s worker microVMs currently hibernated.",
		}),
		SeedCapturesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_nodepool",
			Name:      "seed_captures_total",
			Help:      "Total warm seed k3s-agent Point captures.",
		}),
		FlattensTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_nodepool",
			Name:      "flattens_total",
			Help:      "Total automatic CoW layer-depth flatten operations.",
		}),
		DrainsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_nodepool",
			Name:      "drains_total",
			Help:      "Total successful Kubernetes node cordon/drain operations before hibernation.",
		}),
		DrainFailuresTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "vx_nodepool",
			Name:      "drain_failures_total",
			Help:      "Total failed Kubernetes node drain attempts that aborted hibernation.",
		}),
	}
	reg.MustRegister(
		m.WorkersRunning,
		m.WorkersHibernated,
		m.SeedCapturesTotal,
		m.FlattensTotal,
		m.DrainsTotal,
		m.DrainFailuresTotal,
	)
	return m
}

// HTTPHandler returns an http.Handler serving /metrics and /healthz.
func (a *Autoscaler) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(a.metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	return mux
}

// StartMetricsServer binds addr and serves /metrics and /healthz until ctx is
// canceled, enforcing Slowloris-safe HTTP server timeouts.
func (a *Autoscaler) StartMetricsServer(ctx context.Context, addr string) (string, <-chan error, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{
		Handler:           a.HTTPHandler(),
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
