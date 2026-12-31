package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/nodepool"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

var version = "v0.1.0"

func main() {
	var (
		virtaxTarget        = flag.String("virtax-target", envOr("VIRTAX_TARGET", "127.0.0.1:7400"), "Virtax control-plane gRPC address")
		virtaxTokenEnv      = flag.String("virtax-token-env", "VIRTAX_TOKEN", "Environment variable containing the Virtax bearer token (never pass raw token on CLI)")
		virtaxTokenFile     = flag.String("virtax-token-file", "", "Path to file containing the Virtax bearer token (preferred for K8s projected Secret volumes)")
		virtaxCACert        = flag.String("virtax-ca-cert", envOr("VIRTAX_CA_CERT", ""), "Path to Virtax cluster CA PEM (e.g. .virtax-state/ca.pem from virtax-install)")
		virtaxClientCert    = flag.String("virtax-client-cert", envOr("VIRTAX_CLIENT_CERT", ""), "Optional mTLS client certificate PEM path for Virtax control plane")
		virtaxClientKey     = flag.String("virtax-client-key", envOr("VIRTAX_CLIENT_KEY", ""), "Optional mTLS client private key PEM path for Virtax control plane")
		virtaxTLSServerName = flag.String("virtax-tls-server-name", envOr("VIRTAX_TLS_SERVER_NAME", ""), "Optional TLS SNI server name override when dialing Virtax by IP")
		kubeconfig       = flag.String("kubeconfig", envOr("KUBECONFIG", ""), "Path to kubeconfig (empty uses in-cluster config)")
		poolName         = flag.String("pool", "default", "Worker nodepool name")
		agentImage       = flag.String("agent-image", "rancher/k3s:v1.31.4-k3s1", "OCI image for seed k3s-agent microVM")
		k3sURL           = flag.String("k3s-url", envOr("K3S_URL", ""), "Optional k3s server URL passed to seed worker env as K3S_URL")
		tokenSecretStore = flag.String("token-secret-store", envOr("K3S_TOKEN_SECRET_STORE", ""), "Virtax write-only secret store ID (sto_*) holding K3S_TOKEN (never plaintext)")
		tokenSecretKey   = flag.String("token-secret-key", envOr("K3S_TOKEN_SECRET_KEY", ""), "Secret key inside --token-secret-store for write-only K3S_TOKEN")
		networkID        = flag.String("network-id", "", "Virtax network ID attached to worker microVMs")
		guestService     = flag.String("guest-service", "vx-k8s-guest", "Virtax GuestService name for clone identity reset")
		minWorkers       = flag.Int("min-workers", 0, "Minimum running workers (0 enables full scale-to-zero)")
		maxWorkers       = flag.Int("max-workers", 16, "Maximum concurrent worker microVMs")
		podsPerWorker    = flag.Int("pods-per-worker", 4, "Pending pods per forked k3s worker")
		maxLayerDepth    = flag.Int("max-layer-depth", annotations.DefaultMaxLayerDepth, "Max CoW depth before seed flatten")
		idleTTL          = flag.Duration("idle-ttl", 60*time.Second, "Idle duration before hibernating worker microVM")
		drainTimeout     = flag.Duration("drain-timeout", 30*time.Second, "Grace timeout for cordoning and draining an idle worker node before hibernation")
		cooldown         = flag.Duration("cooldown", 5*time.Second, "Cooldown between scale-up actions")
		reconcileEvery   = flag.Duration("reconcile-interval", 5*time.Second, "Autoscaler reconcile interval")
		metricsAddr      = flag.String("metrics-addr", envOr("VX_NODEPOOL_METRICS_ADDR", "127.0.0.1:9103"), "HTTP listen address for /metrics and /healthz (empty disables; defaults to :9103 to avoid colliding with vx-kubelet :9102)")
		cpus             = flag.Uint("cpus", 2, "vCPUs per worker microVM")
		memMiB           = flag.Uint64("memory-mib", 2048, "RAM (MiB) per worker microVM")
		insecure         = flag.Bool("insecure", false, "Allow plaintext gRPC to Virtax control plane")
		showVersion      = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("vx-nodepool %s\n", version)
		return
	}

	logger := virtax.NewJSONLogger(os.Stdout, slog.LevelInfo)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var vxOpts []virtax.Option
	vxOpts = append(vxOpts, virtax.WithLogger(logger))
	if *insecure {
		vxOpts = append(vxOpts, virtax.WithInsecure())
	} else {
		tlsCfg, tlsErr := virtax.LoadTLSConfig(*virtaxCACert, *virtaxClientCert, *virtaxClientKey, *virtaxTLSServerName)
		if tlsErr != nil {
			logger.Error("failed to load virtax TLS configuration", slog.Any("error", tlsErr))
			os.Exit(1)
		}
		if tlsCfg != nil {
			vxOpts = append(vxOpts, virtax.WithTLSConfig(tlsCfg))
		}
	}
	tok, tokErr := virtax.LoadToken(*virtaxTokenEnv, *virtaxTokenFile)
	if tokErr != nil {
		logger.Error("failed to load virtax bearer token", slog.Any("error", tokErr))
		os.Exit(1)
	}
	if tok != "" {
		if *insecure {
			logger.Warn("sending Virtax bearer token over plaintext gRPC (--insecure); restrict to trusted intra-cluster network only")
		}
		vxOpts = append(vxOpts, virtax.WithToken(tok))
	}
	vxClient, err := virtax.New(*virtaxTarget, vxOpts...)
	if err != nil {
		logger.Error("failed to initialize virtax client", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = vxClient.Close() }()

	restCfg, err := buildKubeConfig(*kubeconfig)
	if err != nil {
		logger.Error("failed to load Kubernetes config", slog.Any("error", err))
		os.Exit(1)
	}
	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		logger.Error("failed to create Kubernetes client", slog.Any("error", err))
		os.Exit(1)
	}

	scaler := nodepool.NewKubeClusterScaler(kubeClient, *poolName, 30*time.Second)
	if err := scaler.Start(ctx); err != nil {
		logger.Error("failed to sync Kubernetes informer caches", slog.Any("error", err))
		os.Exit(1)
	}
	drainer := nodepool.NewK8sNodeDrainer(kubeClient, nodepool.WithDrainLogger(logger))

	as, err := nodepool.New(nodepool.Config{
		Client:           vxClient,
		Scaler:           scaler,
		Drainer:          drainer,
		DrainTimeout:     *drainTimeout,
		PoolName:         *poolName,
		AgentImage:       *agentImage,
		K3SURL:           *k3sURL,
		TokenSecretStore: *tokenSecretStore,
		TokenSecretKey:   *tokenSecretKey,
		CPUs:             uint32(*cpus),
		MemoryBytes:      (*memMiB) << 20,
		NetworkID:        *networkID,
		GuestService:     *guestService,
		MinWorkers:       *minWorkers,
		MaxWorkers:       *maxWorkers,
		PodsPerWorker:    *podsPerWorker,
		MaxLayerDepth:    *maxLayerDepth,
		IdleTTL:          *idleTTL,
		ScaleCooldown:    *cooldown,
		ReconcileEvery:   *reconcileEvery,
		Logger:           logger,
	})
	if err != nil {
		logger.Error("failed to initialize nodepool autoscaler", slog.Any("error", err))
		os.Exit(1)
	}

	if *metricsAddr != "" {
		bound, errCh, mErr := as.StartMetricsServer(ctx, *metricsAddr)
		if mErr != nil {
			logger.Error("failed to start metrics server", slog.String("addr", *metricsAddr), slog.Any("error", mErr))
			os.Exit(1)
		}
		logger.Info("vx-nodepool metrics listening", slog.String("addr", bound))
		go func() {
			if serveErr := <-errCh; serveErr != nil {
				logger.Error("vx-nodepool metrics server exited", slog.Any("error", serveErr))
			}
		}()
	}

	logger.Info("vx-nodepool started",
		slog.String("version", version),
		slog.String("pool", *poolName),
		slog.Int("min_workers", *minWorkers),
		slog.Int("max_workers", *maxWorkers),
	)
	as.Run(ctx)
	logger.Info("vx-nodepool stopped")
}

func buildKubeConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
