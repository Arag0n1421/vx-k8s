// Package provider implements a Virtual Kubelet provider backed by the Virtax
// v0.1.19 gRPC control plane with single-flight warm-Point cloning, automatic
// CoW depth flattening, idle scale-to-zero hibernation, live migration,
// ConfigMap/Secret/EmptyDir projection, per-pod eBPF egress rules, event-driven
// Cluster.Events status sync, and a streaming Kubelet HTTPS API server.
package provider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/pointcache"
	"github.com/Arag0n1421/vx-k8s/internal/probes"
	"github.com/Arag0n1421/vx-k8s/internal/reaper"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
)

const (
	// LabelManaged marks Virtax resources created by vx-kubelet.
	LabelManaged = "virtax.dev/managed-by"
	// LabelPodNamespace records the owning Kubernetes namespace on Virtax resources.
	LabelPodNamespace = "virtax.dev/k8s-namespace"
	// LabelPodName records the owning Kubernetes pod name on Virtax resources.
	LabelPodName = "virtax.dev/k8s-pod"
	// LabelMachineID exposes the backing Virtax machine ID on Pod metadata.
	LabelMachineID = "virtax.dev/machine-id"
	// LabelBootMode records whether the pod booted via "cold" or "point_clone".
	LabelBootMode = "virtax.dev/boot-mode"
	// LabelWorkerNode records which Virtax worker hosts the pod's microVM.
	LabelWorkerNode = "virtax.dev/worker-node"

	// ConditionHibernated signals scale-to-zero hibernation on PodStatus.
	ConditionHibernated corev1.PodConditionType = "VirtaxHibernated"

	// DefaultGuestServiceName is the Virtax guest service attached to pods so
	// cloned microVMs run after-start-from-point identity resets.
	DefaultGuestServiceName = "vx-k8s-guest"
	// DefaultSecretStorePrefix maps env values prefixed with this marker to
	// Virtax's write-only machinepb.EnvValue_Secret (sto_* stores).
	DefaultSecretStorePrefix = "virtax-secret:"
	// DefaultDaemonEndpointPort is the standard Kubelet HTTPS API port.
	DefaultDaemonEndpointPort int32 = 10250

	defaultPollInterval   = 15 * time.Millisecond
	defaultReconcileEvery = 30 * time.Second
	defaultEventWorkers   = 4
	defaultEventQueueSize = 256
	defaultCPUsPerPod     = 1
	defaultMemoryPerPod   = uint64(512) << 20 // 512 MiB
	defaultMaxPodsPerNode = 1024
	maxExecStdinBytes     = 16 << 20 // 16 MiB cap on RunInContainer stdin
)

var (
	_ node.PodLifecycleHandler = (*Provider)(nil)
	_ node.PodNotifier         = (*Provider)(nil)
	_ node.NodeProvider        = (*Provider)(nil)
)

// Config configures a Virtax Virtual Kubelet Provider.
type Config struct {
	Client                  *virtax.Client
	NodeName                string
	Zone                    string
	DaemonEndpointPort      int32
	DefaultNetworkID        string
	AllowCrossNamespaceFork bool // default false for strict multi-tenant isolation
	GuestServiceName        string
	DisableGuestService     bool
	ConfigMapLister         corev1listers.ConfigMapLister
	SecretLister            corev1listers.SecretLister
	SecretStorePrefix       string
	MaxLayerDepth           int
	PointCacheMax           int
	PointCacheTTL           time.Duration
	PollInterval            time.Duration
	ReconcileInterval       time.Duration
	ReaperInterval          time.Duration
	EventWorkers            int
	ProbeDialFunc           probes.DialFunc
	ProbeHTTPClient         *http.Client
	Registry                *prometheus.Registry
	Logger                  *slog.Logger
}

type createState struct {
	done     chan struct{}
	canceled bool
}

type podRecord struct {
	key             string
	pod             *corev1.Pod
	machineID       string
	bootDiskID      string
	extraDiskIDs    []string
	hostID          string
	exposeHost      string
	pointID         string // source point used to clone (if any)
	capturedPointID string // warm point captured from this pod (if any)
	templateKey     string
	templateInput   annotations.TemplateInput
	bootMode        string // "cold" | "point_clone"
	workerNode      string
	podIP           string
	depth           int
	hibernated      bool
	deleting        bool
	deleteDone      chan struct{}
	lastMoveTarget  string
	initStatuses    []corev1.ContainerStatus
	sidecars        []sidecarRecord
	containerReady  map[string]bool
	restartCounts   map[string]int32
	restarting      bool
	probeCancel     context.CancelFunc
	moveMu          sync.Mutex
}

type podEventTask struct {
	machineID string
	ev        *clustercontrolpb.Event
}

// Provider bridges Kubernetes pods scheduled onto a virtual-kubelet node to
// Virtax microVMs.
type Provider struct {
	cfg         Config
	client      *virtax.Client
	logger      *slog.Logger
	metrics     *Metrics
	cache       *pointcache.Cache
	reaper      *reaper.Reaper
	probeRunner *probes.Runner
	pollInt     time.Duration
	recInt      time.Duration
	evQueue     chan podEventTask
	reconcileCh chan struct{}

	mu             sync.RWMutex
	pods           map[string]*podRecord
	machineToPod   map[string]string
	inFlightCreate map[string]*createState
	notifyPod      func(*corev1.Pod)
	notifyNode     func(*corev1.Node)
	lastEventAt    uint64

	watchStarted atomic.Bool
	watchWG      sync.WaitGroup
	probeWG      sync.WaitGroup
}

// New constructs a Virtax Virtual Kubelet Provider.
func New(cfg Config) (*Provider, error) {
	if cfg.Client == nil {
		return nil, errors.New("provider: Virtax client is required")
	}
	if strings.TrimSpace(cfg.Zone) == "" {
		cfg.Zone = "default"
	}
	if strings.TrimSpace(cfg.NodeName) == "" {
		cfg.NodeName = "virtax-" + cfg.Zone
	}
	if cfg.DaemonEndpointPort <= 0 {
		cfg.DaemonEndpointPort = DefaultDaemonEndpointPort
	}
	if !cfg.DisableGuestService && strings.TrimSpace(cfg.GuestServiceName) == "" {
		cfg.GuestServiceName = DefaultGuestServiceName
	}
	if strings.TrimSpace(cfg.SecretStorePrefix) == "" {
		cfg.SecretStorePrefix = DefaultSecretStorePrefix
	}
	if cfg.MaxLayerDepth <= 0 {
		cfg.MaxLayerDepth = annotations.DefaultMaxLayerDepth
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultReconcileEvery
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = 1 * time.Second
	}
	if cfg.EventWorkers <= 0 {
		cfg.EventWorkers = defaultEventWorkers
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}

	p := &Provider{
		cfg:            cfg,
		client:         cfg.Client,
		logger:         cfg.Logger,
		metrics:        NewMetrics(cfg.Registry),
		pollInt:        cfg.PollInterval,
		recInt:         cfg.ReconcileInterval,
		evQueue:        make(chan podEventTask, defaultEventQueueSize),
		reconcileCh:    make(chan struct{}, 1),
		pods:           make(map[string]*podRecord),
		machineToPod:   make(map[string]string),
		inFlightCreate: make(map[string]*createState),
	}

	p.cache = pointcache.New(pointcache.Config{
		MaxEntries:    cfg.PointCacheMax,
		TTL:           cfg.PointCacheTTL,
		MaxLayerDepth: cfg.MaxLayerDepth,
		OnUnpin: func(ctx context.Context, entry pointcache.Entry) error {
			_, err := p.client.Points.Unpin(ctx, &pointpb.UnpinRequest{Point: entry.PointID})
			if err != nil && !virtax.IsNotFound(err) {
				p.logger.Warn("failed to unpin evicted point",
					slog.String("point_id", entry.PointID),
					slog.Any("error", err),
				)
			}
			return err
		},
	})

	p.reaper = reaper.New(reaper.Config{
		ScanInterval:  cfg.ReaperInterval,
		MaxConcurrent: 8,
		Logger:        cfg.Logger,
		Hibernate: func(ctx context.Context, podKey, machineID string) error {
			_, err := p.client.HibernateAndWait(ctx, machineID, p.pollInt)
			if virtax.IsNotFound(err) {
				p.reaper.Untrack(podKey)
				return nil
			}
			return err
		},
		OnHibernated: func(podKey, _ string) {
			p.markPodHibernated(podKey, true)
		},
	})

	p.probeRunner = probes.NewRunner(probes.Config{
		Client:     cfg.Client,
		DialFunc:   cfg.ProbeDialFunc,
		HTTPClient: cfg.ProbeHTTPClient,
		Logger:     cfg.Logger,
	})

	return p, nil
}

// Metrics returns the provider's Prometheus metrics container.
func (p *Provider) Metrics() *Metrics {
	return p.metrics
}

// Cache returns the provider's warm-Point cache (for inspection/stats).
func (p *Provider) Cache() *pointcache.Cache {
	return p.cache
}

// Reaper returns the provider's idle hibernation reaper.
func (p *Provider) Reaper() *reaper.Reaper {
	return p.reaper
}

// TouchActivity resets the idle hibernation timer for namespace/name.
func (p *Provider) TouchActivity(namespace, name string) {
	p.reaper.TouchActivity(podKey(namespace, name))
}

// RunReaper starts the idle hibernation loop until ctx is canceled.
func (p *Provider) RunReaper(ctx context.Context) {
	p.reaper.Run(ctx)
}

// Wait blocks until background watcher and liveness probe goroutines exit.
func (p *Provider) Wait() {
	p.watchWG.Wait()
	p.probeWG.Wait()
}

// SetDaemonEndpointPort updates the kubelet daemon port advertised in
// Node.Status.DaemonEndpoints (useful when binding ":0" in tests).
func (p *Provider) SetDaemonEndpointPort(port int32) {
	if port <= 0 {
		return
	}
	p.mu.Lock()
	p.cfg.DaemonEndpointPort = port
	p.mu.Unlock()
}

// ConfigureNode populates initial Node metadata, labels, taints, and live
// capacity/allocatable derived from Virtax Cluster.Totals.
func (p *Provider) ConfigureNode(ctx context.Context, n *corev1.Node) error {
	if n == nil {
		return errdefs.InvalidInput("node must not be nil")
	}
	n.Name = p.cfg.NodeName
	if n.Labels == nil {
		n.Labels = make(map[string]string)
	}
	n.Labels["type"] = "virtual-kubelet"
	n.Labels["kubernetes.io/role"] = "agent"
	n.Labels["kubernetes.io/os"] = "linux"
	n.Labels["kubernetes.io/arch"] = "amd64"
	n.Labels["virtax.dev/zone"] = p.cfg.Zone

	n.Spec.Taints = []corev1.Taint{
		{
			Key:    "virtual-kubelet.io/provider",
			Value:  "virtax",
			Effect: corev1.TaintEffectNoSchedule,
		},
	}

	status, err := p.buildNodeStatus(ctx)
	if err != nil {
		return err
	}
	n.Status = *status
	return nil
}

// Ping satisfies node.NodeProvider heartbeat checks against Virtax Cluster.Version.
func (p *Provider) Ping(ctx context.Context) error {
	_, err := p.client.Cluster.Version(ctx, &clustercontrolpb.VersionRequest{})
	return err
}

// NotifyNodeStatus satisfies node.NodeProvider and pushes live node status
// updates when Virtax worker capacity changes.
func (p *Provider) NotifyNodeStatus(ctx context.Context, cb func(*corev1.Node)) {
	p.mu.Lock()
	p.notifyNode = cb
	p.mu.Unlock()
	if cb == nil {
		return
	}
	p.watchWG.Add(1)
	go func() {
		defer p.watchWG.Done()
		ticker := time.NewTicker(p.recInt)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.emitNodeStatus(ctx)
			}
		}
	}()
}

func (p *Provider) emitNodeStatus(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	p.mu.RLock()
	cb := p.notifyNode
	p.mu.RUnlock()
	if cb == nil {
		return
	}
	st, err := p.buildNodeStatus(ctx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed to refresh node status from virtax", slog.Any("error", err))
		}
		return
	}
	if ctx.Err() != nil {
		return
	}
	cb(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: p.cfg.NodeName},
		Status:     *st,
	})
}

func (p *Provider) buildNodeStatus(ctx context.Context) (*corev1.NodeStatus, error) {
	totals, err := p.client.Cluster.Totals(ctx, &clustercontrolpb.TotalsRequest{})
	if err != nil {
		return nil, fmt.Errorf("fetch virtax cluster totals: %w", err)
	}
	cpus := int64(totals.GetCpus())
	if cpus <= 0 {
		cpus = 1
	}
	mem := int64(totals.GetMemory())
	if mem <= 0 {
		mem = 1 << 30
	}
	p.mu.RLock()
	daemonPort := p.cfg.DaemonEndpointPort
	p.mu.RUnlock()
	res := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewQuantity(cpus, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(mem, resource.BinarySI),
		corev1.ResourcePods:   *resource.NewQuantity(defaultMaxPodsPerNode, resource.DecimalSI),
	}
	now := metav1.Now()
	return &corev1.NodeStatus{
		Capacity:    res,
		Allocatable: res.DeepCopy(),
		Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastHeartbeatTime: now, LastTransitionTime: now, Reason: "VirtaxReady", Message: "Virtax control plane reachable"},
			{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse, LastHeartbeatTime: now, LastTransitionTime: now, Reason: "NoMemoryPressure"},
			{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse, LastHeartbeatTime: now, LastTransitionTime: now, Reason: "NoDiskPressure"},
			{Type: corev1.NodePIDPressure, Status: corev1.ConditionFalse, LastHeartbeatTime: now, LastTransitionTime: now, Reason: "NoPIDPressure"},
		},
		DaemonEndpoints: corev1.NodeDaemonEndpoints{
			KubeletEndpoint: corev1.DaemonEndpoint{Port: daemonPort},
		},
		NodeInfo: corev1.NodeSystemInfo{
			Architecture:    "amd64",
			OperatingSystem: "linux",
			KubeletVersion:  "v1.31.0-vx-k8s",
		},
	}, nil
}
