package provider

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

const (
	defaultStreamIdleTimeout     = 4 * time.Hour
	defaultStreamCreationTimeout = 30 * time.Second
)

// KubeletServerConfig configures the Kubelet HTTPS API server attached via
// virtual-kubelet/node/api.AttachPodRoutes.
type KubeletServerConfig struct {
	Addr                  string
	CertFile              string
	KeyFile               string
	ClientCAFile          string
	StreamIdleTimeout     time.Duration
	StreamCreationTimeout time.Duration
	Debug                 bool
}

// KubeletHTTPHandler returns an http.Handler wired with Virtual-Kubelet's
// canonical pod routes (/runningpods/, /pods, /containerLogs/..., /exec/...,
// /stats/summary).
func (p *Provider) KubeletHTTPHandler(debug bool) http.Handler {
	return p.kubeletHTTPHandler(KubeletServerConfig{Debug: debug})
}

func (p *Provider) kubeletHTTPHandler(cfg KubeletServerConfig) http.Handler {
	idleTimeout := cfg.StreamIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultStreamIdleTimeout
	}
	creationTimeout := cfg.StreamCreationTimeout
	if creationTimeout <= 0 {
		creationTimeout = defaultStreamCreationTimeout
	}
	mux := http.NewServeMux()
	api.AttachPodRoutes(api.PodHandlerConfig{
		RunInContainer:        p.RunInContainer,
		GetContainerLogs:      p.GetContainerLogs,
		GetPods:               p.GetPods,
		GetPodsFromKubernetes: p.GetPods,
		GetStatsSummary:       p.GetStatsSummary,
		StreamIdleTimeout:     idleTimeout,
		StreamCreationTimeout: creationTimeout,
	}, mux, cfg.Debug)
	return mux
}

// StartKubeletServer binds cfg.Addr and serves the Kubelet API (TLS 1.2+ with
// optional mTLS client CA verification when CertFile and KeyFile are set).
// ReadHeaderTimeout defends against Slowloris attacks while ReadTimeout and
// WriteTimeout intentionally remain 0 so long-lived log tails and exec streams
// are never severed mid-session.
func (p *Provider) StartKubeletServer(ctx context.Context, cfg KubeletServerConfig) (string, <-chan error, error) {
	if cfg.Addr == "" {
		cfg.Addr = fmt.Sprintf(":%d", DefaultDaemonEndpointPort)
	}
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return "", nil, fmt.Errorf("provider: both CertFile and KeyFile must be provided together for kubelet TLS")
	}

	var tlsCfg *tls.Config
	if cfg.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return "", nil, fmt.Errorf("provider: load kubelet TLS keypair: %w", err)
		}
		tlsCfg = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}
		if cfg.ClientCAFile != "" {
			caPEM, err := os.ReadFile(cfg.ClientCAFile)
			if err != nil {
				return "", nil, fmt.Errorf("provider: read kubelet client CA %q: %w", cfg.ClientCAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return "", nil, fmt.Errorf("provider: no valid PEM certificates in kubelet client CA %q", cfg.ClientCAFile)
			}
			tlsCfg.ClientCAs = pool
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}

	lis, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return "", nil, err
	}
	if tcpAddr, ok := lis.Addr().(*net.TCPAddr); ok && tcpAddr.Port > 0 {
		p.SetDaemonEndpointPort(int32(tcpAddr.Port))
	} else if _, portStr, splitErr := net.SplitHostPort(lis.Addr().String()); splitErr == nil {
		if portNum, convErr := strconv.Atoi(portStr); convErr == nil && portNum > 0 {
			p.SetDaemonEndpointPort(int32(portNum))
		}
	}

	srv := &http.Server{
		Handler:           p.kubeletHTTPHandler(cfg),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1 MiB
	}

	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		var serveErr error
		if tlsCfg != nil {
			serveErr = srv.Serve(tls.NewListener(lis, tlsCfg))
		} else {
			serveErr = srv.Serve(lis)
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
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

// GetStatsSummary returns node-level and per-pod resource statistics backed by
// Virtax Cluster.Totals and Machine.List so `kubectl top pod` and HPA can
// consume real allocation/state data. Hibernated microVMs report 0 active
// CPU/memory honestly.
func (p *Provider) GetStatsSummary(ctx context.Context) (*statsv1alpha1.Summary, error) {
	now := metav1.Now()
	totals, err := p.client.Cluster.Totals(ctx, &clustercontrolpb.TotalsRequest{})
	if err != nil {
		return nil, fmt.Errorf("fetch virtax totals for stats summary: %w", err)
	}
	machinesResp, err := p.client.Machines.List(ctx, &machinecontrolpb.ListRequest{
		Matching: &machinepb.Matching{
			Labels: map[string]string{LabelManaged: "vx-kubelet"},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("list virtax machines for stats summary: %w", err)
	}
	mcByID := make(map[string]*clusterpb.Placed, len(machinesResp.GetMachines()))
	for _, mc := range machinesResp.GetMachines() {
		mcByID[mc.GetId()] = mc
	}

	type snap struct {
		namespace  string
		name       string
		uid        string
		machineID  string
		hibernated bool
		containers []string
	}
	p.mu.RLock()
	snaps := make([]snap, 0, len(p.pods))
	for _, rec := range p.pods {
		if rec.deleting {
			continue
		}
		cNames := make([]string, 0, len(rec.pod.Spec.Containers))
		for _, c := range rec.pod.Spec.Containers {
			cNames = append(cNames, c.Name)
		}
		snaps = append(snaps, snap{
			namespace:  rec.pod.Namespace,
			name:       rec.pod.Name,
			uid:        string(rec.pod.UID),
			machineID:  rec.machineID,
			hibernated: rec.hibernated,
			containers: cNames,
		})
	}
	p.mu.RUnlock()

	var (
		totalNodeMem = totals.GetMemory()
		usedNodeMem  uint64
		usedNanoCPU  uint64
		podStats     = make([]statsv1alpha1.PodStats, 0, len(snaps))
	)
	for _, s := range snaps {
		mc := mcByID[s.machineID]
		startTime := now
		var (
			memBytes uint64
			nanoCPU  uint64
			ifName   = defaultNetDeviceName
		)
		if mc != nil {
			if mc.GetMade() != nil {
				startTime = metav1.NewTime(mc.GetMade().AsTime())
			}
			for _, dev := range mc.GetShape().GetDevices() {
				if n := dev.GetNet(); n != nil && n.GetName() != "" {
					ifName = n.GetName()
					break
				}
			}
			if mc.GetPhase() != machinepb.Phase_PHASE_HIBERNATED && mc.GetPhase() != machinepb.Phase_PHASE_STOPPED {
				memBytes = mc.GetShape().GetMemory()
				nanoCPU = uint64(mc.GetShape().GetCpus()) * 1_000_000_000
			}
		} else if !s.hibernated {
			memBytes = defaultMemoryPerPod
			nanoCPU = uint64(defaultCPUsPerPod) * 1_000_000_000
		}
		usedNodeMem += memBytes
		usedNanoCPU += nanoCPU

		cStats := make([]statsv1alpha1.ContainerStats, 0, len(s.containers))
		for _, cName := range s.containers {
			cm := memBytes
			cc := nanoCPU
			cStats = append(cStats, statsv1alpha1.ContainerStats{
				Name:      cName,
				StartTime: startTime,
				CPU: &statsv1alpha1.CPUStats{
					Time:           now,
					UsageNanoCores: &cc,
				},
				Memory: &statsv1alpha1.MemoryStats{
					Time:            now,
					UsageBytes:      &cm,
					WorkingSetBytes: &cm,
				},
			})
		}

		zero := uint64(0)
		pm := memBytes
		pc := nanoCPU
		podStats = append(podStats, statsv1alpha1.PodStats{
			PodRef: statsv1alpha1.PodReference{
				Name:      s.name,
				Namespace: s.namespace,
				UID:       s.uid,
			},
			StartTime:  startTime,
			Containers: cStats,
			CPU: &statsv1alpha1.CPUStats{
				Time:           now,
				UsageNanoCores: &pc,
			},
			Memory: &statsv1alpha1.MemoryStats{
				Time:            now,
				UsageBytes:      &pm,
				WorkingSetBytes: &pm,
			},
			Network: &statsv1alpha1.NetworkStats{
				Time: now,
				InterfaceStats: statsv1alpha1.InterfaceStats{
					Name:    ifName,
					RxBytes: &zero,
					TxBytes: &zero,
				},
			},
		})
	}

	var availMem uint64
	if totalNodeMem > usedNodeMem {
		availMem = totalNodeMem - usedNodeMem
	}
	return &statsv1alpha1.Summary{
		Node: statsv1alpha1.NodeStats{
			NodeName:  p.cfg.NodeName,
			StartTime: now,
			CPU: &statsv1alpha1.CPUStats{
				Time:           now,
				UsageNanoCores: &usedNanoCPU,
			},
			Memory: &statsv1alpha1.MemoryStats{
				Time:            now,
				UsageBytes:      &usedNodeMem,
				WorkingSetBytes: &usedNodeMem,
				AvailableBytes:  &availMem,
			},
		},
		Pods: podStats,
	}, nil
}
