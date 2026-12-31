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
	"github.com/Arag0n1421/vx-k8s/internal/provider"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/virtual-kubelet/virtual-kubelet/node"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/record"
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
		kubeconfig      = flag.String("kubeconfig", envOr("KUBECONFIG", ""), "Path to kubeconfig (empty uses in-cluster config)")
		nodeName        = flag.String("node-name", envOr("VX_NODE_NAME", ""), "Virtual Kubernetes node name (defaults to virtax-<zone>)")
		zone            = flag.String("zone", envOr("VX_ZONE", "default"), "Virtax zone label")
		networkID           = flag.String("network-id", envOr("VX_NETWORK_ID", ""), "Default Virtax network ID attached to pod microVMs")
		metricsAddr         = flag.String("metrics-addr", envOr("VX_METRICS_ADDR", ":9102"), "HTTP bind address for /metrics, /healthz, /readyz")
		kubeletBind         = flag.String("kubelet-bind", envOr("VX_KUBELET_BIND", "0.0.0.0"), "Bind IP for the Kubelet HTTP/HTTPS API server")
		kubeletPort         = flag.Int("kubelet-port", 10250, "Port for the Kubelet HTTP/HTTPS API server (0 disables)")
		kubeletCert         = flag.String("kubelet-cert", envOr("VX_KUBELET_CERT", ""), "TLS certificate PEM path for the Kubelet HTTPS API server")
		kubeletKey          = flag.String("kubelet-key", envOr("VX_KUBELET_KEY", ""), "TLS private key PEM path for the Kubelet HTTPS API server")
		kubeletClientCA     = flag.String("kubelet-client-ca", envOr("VX_KUBELET_CLIENT_CA", ""), "Optional client CA PEM path enabling mTLS on the Kubelet HTTPS API server")
		guestServiceName    = flag.String("guest-service-name", envOr("VX_GUEST_SERVICE", provider.DefaultGuestServiceName), "Virtax guest service attached to pods for clone identity resets")
		disableGuestService = flag.Bool("disable-guest-service", false, "Disable attaching vx-k8s-guest to Inside.Services (for bare images without manifest)")
		secretStorePrefix   = flag.String("secret-store-prefix", envOr("VX_SECRET_STORE_PREFIX", provider.DefaultSecretStorePrefix), "Env value prefix mapping <store>/<key> onto Virtax EnvValue_Secret")
		maxLayerDepth       = flag.Int("max-layer-depth", annotations.DefaultMaxLayerDepth, "Max CoW snapshot chain depth before auto-flattening")
		allowXNSFork        = flag.Bool("allow-cross-namespace-fork", false, "Allow virtax.dev/fork-from across Kubernetes namespaces (disabled by default)")
		insecure            = flag.Bool("insecure", false, "Allow plaintext gRPC to Virtax control plane (intra-cluster only)")
		showVersion         = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("vx-kubelet %s\n", version)
		return
	}

	logger := virtax.NewJSONLogger(os.Stdout, slog.LevelInfo)
	slog.SetDefault(logger)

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

	effectiveNode := *nodeName
	if effectiveNode == "" {
		effectiveNode = "virtax-" + *zone
	}

	podFactory := informers.NewSharedInformerFactoryWithOptions(
		kubeClient,
		30*time.Second,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", effectiveNode).String()
		}),
	)
	scmFactory := informers.NewSharedInformerFactory(kubeClient, 30*time.Second)

	prov, err := provider.New(provider.Config{
		Client:                  vxClient,
		NodeName:                effectiveNode,
		Zone:                    *zone,
		DaemonEndpointPort:      int32(*kubeletPort),
		DefaultNetworkID:        *networkID,
		AllowCrossNamespaceFork: *allowXNSFork,
		GuestServiceName:        *guestServiceName,
		DisableGuestService:     *disableGuestService,
		ConfigMapLister:         scmFactory.Core().V1().ConfigMaps().Lister(),
		SecretLister:            scmFactory.Core().V1().Secrets().Lister(),
		SecretStorePrefix:       *secretStorePrefix,
		MaxLayerDepth:           *maxLayerDepth,
		Logger:                  logger,
	})
	if err != nil {
		logger.Error("failed to initialize provider", slog.Any("error", err))
		os.Exit(1)
	}

	boundAddr, metricsErrCh, err := prov.StartMetricsServer(ctx, *metricsAddr)
	if err != nil {
		logger.Error("failed to start metrics server", slog.String("addr", *metricsAddr), slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("metrics and health server listening", slog.String("addr", boundAddr), slog.String("node", effectiveNode))

	var kubeletErrCh <-chan error
	if *kubeletPort > 0 {
		kubeletAddr := fmt.Sprintf("%s:%d", *kubeletBind, *kubeletPort)
		if *kubeletCert == "" && *kubeletKey == "" {
			logger.Warn("kubelet API server starting without TLS (--kubelet-cert/--kubelet-key unset); restrict to trusted network or supply TLS certs for production")
		}
		kBound, kErrs, kErr := prov.StartKubeletServer(ctx, provider.KubeletServerConfig{
			Addr:         kubeletAddr,
			CertFile:     *kubeletCert,
			KeyFile:      *kubeletKey,
			ClientCAFile: *kubeletClientCA,
			Debug:        true,
		})
		if kErr != nil {
			logger.Error("failed to start kubelet API server", slog.String("addr", kubeletAddr), slog.Any("error", kErr))
			os.Exit(1)
		}
		kubeletErrCh = kErrs
		logger.Info("kubelet API server listening", slog.String("addr", kBound), slog.Bool("tls", *kubeletCert != ""), slog.Bool("mtls", *kubeletClientCA != ""))
	}

	go prov.RunReaper(ctx)

	nodeObj := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: effectiveNode},
	}
	if err := prov.ConfigureNode(ctx, nodeObj); err != nil {
		logger.Error("failed to configure virtual node from Virtax", slog.Any("error", err))
		os.Exit(1)
	}
	if restored, resyncErr := prov.Resync(ctx); resyncErr != nil {
		logger.Warn("initial cluster resync failed; continuing with empty pod cache", slog.Any("error", resyncErr))
	} else if restored > 0 {
		logger.Info("restored running pods from Virtax cluster state", slog.Int("pods", restored))
	}

	nodeCtrl, err := node.NewNodeController(
		prov,
		nodeObj,
		kubeClient.CoreV1().Nodes(),
		node.WithNodeEnableLeaseV1(kubeClient.CoordinationV1().Leases(corev1.NamespaceNodeLease), 40),
		node.WithNodePingInterval(10*time.Second),
		node.WithNodeStatusUpdateInterval(30*time.Second),
	)
	if err != nil {
		logger.Error("failed to create node controller", slog.Any("error", err))
		os.Exit(1)
	}

	broadcaster := record.NewBroadcaster()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kubeClient.CoreV1().Events("")})
	defer broadcaster.Shutdown()
	recorder := broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "vx-kubelet", Host: effectiveNode})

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
			return pod.Spec.NodeName == effectiveNode
		},
	})
	if err != nil {
		logger.Error("failed to create pod controller", slog.Any("error", err))
		os.Exit(1)
	}

	podFactory.Start(ctx.Done())
	scmFactory.Start(ctx.Done())

	errCh := make(chan error, 2)
	go func() { errCh <- nodeCtrl.Run(ctx) }()
	go func() { errCh <- podCtrl.Run(ctx, 4) }()

	logger.Info("vx-kubelet started",
		slog.String("version", version),
		slog.String("node", effectiveNode),
		slog.String("virtax_target", *virtaxTarget),
	)

	select {
	case <-ctx.Done():
		logger.Info("shutting down vx-kubelet gracefully")
	case err := <-errCh:
		if err != nil && ctx.Err() == nil {
			logger.Error("controller exited unexpectedly", slog.Any("error", err))
			stop()
		}
	case err := <-metricsErrCh:
		if err != nil && ctx.Err() == nil {
			logger.Error("metrics server exited unexpectedly", slog.Any("error", err))
			stop()
		}
	case err := <-kubeletErrCh:
		if err != nil && ctx.Err() == nil {
			logger.Error("kubelet API server exited unexpectedly", slog.Any("error", err))
			stop()
		}
	}
	prov.Wait()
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
