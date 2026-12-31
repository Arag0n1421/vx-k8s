// Package nodepool implements vx-nodepool, a warm-Point burst autoscaler for
// k3s worker microVMs running on Virtax. It boots a single seed k3s-agent VM,
// captures and pins a warm Point, wakes hibernated workers before forking new
// clones, flattens CoW depth automatically, and hibernates idle workers to zero
// compute/RAM past IdleTTL.
package nodepool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/prometheus/client_golang/prometheus"
)

// WorkerState tracks the lifecycle state of a managed k3s worker microVM.
type WorkerState string

const (
	StateRunning    WorkerState = "running"
	StateHibernated WorkerState = "hibernated"
)

// ClusterScaler abstracts reading scheduling pressure from Kubernetes (backed
// by client-go informers in production or a queue simulator in tests/demos).
type ClusterScaler interface {
	PendingPods(ctx context.Context) (int, error)
	ReadyWorkers(ctx context.Context) (int, error)
}

// Config configures the Autoscaler.
type Config struct {
	Client           *virtax.Client
	Scaler           ClusterScaler
	Drainer          NodeDrainer   // optional; cordons/drains before hibernate & uncordons after wake
	DrainTimeout     time.Duration // defaults to 30s
	PoolName         string
	AgentImage       string
	K3SURL           string // optional K3S_URL injected into seed worker env
	TokenSecretStore string // optional Virtax sto_* store ID for write-only K3S_TOKEN
	TokenSecretKey   string // optional secret name within TokenSecretStore for K3S_TOKEN
	CPUs             uint32
	MemoryBytes      uint64
	NetworkID        string
	GuestService     string // e.g. "vx-k8s-guest"
	GuestConfig      string // optional JSON passed to GuestService
	MinWorkers       int
	MaxWorkers       int
	PodsPerWorker    int
	MaxLayerDepth    int
	IdleTTL          time.Duration
	ScaleCooldown    time.Duration
	PollInterval     time.Duration
	ReconcileEvery   time.Duration
	Registry         *prometheus.Registry
	Logger           *slog.Logger
	Now              func() time.Time
}

// Worker describes a managed worker microVM snapshot.
type Worker struct {
	ID          string
	MachineID   string
	DiskID      string
	NodeName    string // Virtax host worker running this microVM
	K8sNodeName string // Kubernetes node name (defaults to ID)
	State       WorkerState
	Depth       int
	FromPoint   string
	LastBusyAt  time.Time
}

// Decision summarizes the actions taken during one Reconcile cycle.
type Decision struct {
	PendingPods   int
	RunningBefore int
	Woken         int
	Forked        int
	Hibernated    int
	Flattened     bool
	SeedPointID   string
	RunningAfter  int
}

// Stats reports cumulative autoscaler counters.
type Stats struct {
	SeedCaptures  int64
	Flattens      int64
	TotalWoken    int64
	TotalForked   int64
	TotalHibed    int64
	Drains        int64
	DrainFailures int64
}

// Autoscaler manages a pool of k3s worker microVMs backed by a pinned warm Point.
type Autoscaler struct {
	cfg     Config
	metrics *Metrics

	mu          sync.Mutex
	seedPointID string
	seedDiskID  string
	pointDepth  int
	nextSeq     int
	workers     map[string]*Worker
	lastScaleAt time.Time
	stats       Stats
}

// New constructs an Autoscaler.
func New(cfg Config) (*Autoscaler, error) {
	if cfg.Client == nil {
		return nil, errors.New("nodepool: Virtax client is required")
	}
	if cfg.Scaler == nil {
		return nil, errors.New("nodepool: ClusterScaler is required")
	}
	if strings.TrimSpace(cfg.PoolName) == "" {
		cfg.PoolName = "default"
	}
	if strings.TrimSpace(cfg.AgentImage) == "" {
		cfg.AgentImage = "rancher/k3s:v1.31.4-k3s1"
	}
	if cfg.CPUs == 0 {
		cfg.CPUs = 2
	}
	if cfg.MemoryBytes == 0 {
		cfg.MemoryBytes = uint64(2) << 30
	}
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = 10
	}
	if cfg.MinWorkers < 0 {
		cfg.MinWorkers = 0
	}
	if cfg.MinWorkers > cfg.MaxWorkers {
		cfg.MinWorkers = cfg.MaxWorkers
	}
	if cfg.PodsPerWorker <= 0 {
		cfg.PodsPerWorker = 1
	}
	if cfg.MaxLayerDepth <= 0 {
		cfg.MaxLayerDepth = 8
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = 60 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 15 * time.Millisecond
	}
	if cfg.ReconcileEvery <= 0 {
		cfg.ReconcileEvery = 5 * time.Second
	}
	if (cfg.TokenSecretStore == "") != (cfg.TokenSecretKey == "") {
		return nil, errors.New("nodepool: TokenSecretStore and TokenSecretKey must both be set or both empty")
	}
	if cfg.TokenSecretStore != "" {
		if err := validateSecretRef(cfg.TokenSecretStore, cfg.TokenSecretKey); err != nil {
			return nil, err
		}
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	return &Autoscaler{
		cfg:     cfg,
		metrics: NewMetrics(cfg.Registry),
		workers: make(map[string]*Worker),
	}, nil
}

// Metrics returns the autoscaler's Prometheus metrics container.
func (a *Autoscaler) Metrics() *Metrics {
	return a.metrics
}

// Run executes Reconcile on a ticker until ctx is canceled.
func (a *Autoscaler) Run(ctx context.Context) {
	ticker := time.NewTicker(a.cfg.ReconcileEvery)
	defer ticker.Stop()
	for {
		if _, err := a.Reconcile(ctx); err != nil && ctx.Err() == nil {
			a.cfg.Logger.Warn("nodepool reconcile failed", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Workers returns a snapshot copy of tracked workers.
func (a *Autoscaler) Workers() []Worker {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Worker, 0, len(a.workers))
	for _, w := range a.workers {
		out = append(out, *w)
	}
	return out
}

// Stats returns cumulative autoscaler counters.
func (a *Autoscaler) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats
}

// Reconcile performs a single serialized, single-flight scaling decision.
func (a *Autoscaler) Reconcile(ctx context.Context) (Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer a.syncWorkerGaugesLocked()

	pending, err := a.cfg.Scaler.PendingPods(ctx)
	if err != nil {
		return Decision{}, fmt.Errorf("read pending pods: %w", err)
	}

	now := a.cfg.Now()
	running, hibernated := a.partitionWorkersLocked()
	dec := Decision{
		PendingPods:   pending,
		RunningBefore: len(running),
		SeedPointID:   a.seedPointID,
	}

	if pending > 0 {
		// Mark running workers active so they are not reaped while demand exists.
		for _, w := range running {
			w.LastBusyAt = now
		}

		need := (pending-1)/a.cfg.PodsPerWorker + 1
		headroom := a.cfg.MaxWorkers - len(running)
		if headroom < 0 {
			headroom = 0
		}
		if need > headroom {
			need = headroom
		}
		if need > 0 && a.cfg.ScaleCooldown > 0 && !a.lastScaleAt.IsZero() && now.Sub(a.lastScaleAt) < a.cfg.ScaleCooldown {
			dec.RunningAfter = len(running)
			return dec, nil
		}

		if err := a.scaleUpLocked(ctx, now, hibernated, need, &dec); err != nil {
			runningNow, _ := a.partitionWorkersLocked()
			dec.RunningAfter = len(runningNow)
			return dec, err
		}
		if dec.Woken > 0 || dec.Forked > 0 {
			a.lastScaleAt = now
		}
	} else {
		// Maintain MinWorkers floor even when pending == 0 (e.g. cold startup).
		if deficit := a.cfg.MinWorkers - len(running); deficit > 0 {
			if err := a.scaleUpLocked(ctx, now, hibernated, deficit, &dec); err != nil {
				runningNow, _ := a.partitionWorkersLocked()
				dec.RunningAfter = len(runningNow)
				return dec, err
			}
			if dec.Woken > 0 || dec.Forked > 0 {
				a.lastScaleAt = now
			}
			runningAfter, _ := a.partitionWorkersLocked()
			dec.RunningAfter = len(runningAfter)
			return dec, nil
		}

		// Idle scale-to-zero hibernation down to MinWorkers (least-recently-busy first).
		canHibernate := len(running) - a.cfg.MinWorkers
		for _, w := range running {
			if canHibernate <= 0 {
				break
			}
			if now.Sub(w.LastBusyAt) < a.cfg.IdleTTL {
				continue
			}
			if a.cfg.Drainer != nil {
				k8sNode := workerK8sNodeName(w)
				if dErr := a.cfg.Drainer.CordonAndDrain(ctx, k8sNode, a.cfg.DrainTimeout); dErr != nil {
					a.stats.DrainFailures++
					a.metrics.DrainFailuresTotal.Inc()
					return dec, fmt.Errorf("drain idle worker %q (node %q) before hibernate: %w", w.ID, k8sNode, dErr)
				}
				a.stats.Drains++
				a.metrics.DrainsTotal.Inc()
			}
			if _, hErr := a.cfg.Client.HibernateAndWait(ctx, w.MachineID, a.cfg.PollInterval); hErr != nil {
				if virtax.IsNotFound(hErr) {
					delete(a.workers, w.ID)
					canHibernate--
					continue
				}
				return dec, fmt.Errorf("hibernate idle worker %q: %w", w.ID, hErr)
			}
			w.State = StateHibernated
			dec.Hibernated++
			a.stats.TotalHibed++
			canHibernate--
		}
	}

	runningAfter, _ := a.partitionWorkersLocked()
	dec.RunningAfter = len(runningAfter)
	return dec, nil
}

func (a *Autoscaler) scaleUpLocked(ctx context.Context, now time.Time, hibernated []*Worker, need int, dec *Decision) error {
	// Step 1: Cost-optimal wake-before-fork for hibernated workers (most-recently-busy first).
	for _, w := range hibernated {
		if need <= 0 {
			break
		}
		if _, wErr := a.cfg.Client.WakeAndWait(ctx, w.MachineID, a.cfg.PollInterval); wErr != nil {
			if virtax.IsNotFound(wErr) {
				delete(a.workers, w.ID)
				continue
			}
			return fmt.Errorf("wake hibernated worker %q: %w", w.ID, wErr)
		}
		w.State = StateRunning
		w.LastBusyAt = now
		dec.Woken++
		a.stats.TotalWoken++
		need--
		if a.cfg.Drainer != nil {
			k8sNode := workerK8sNodeName(w)
			if uErr := a.cfg.Drainer.Uncordon(ctx, k8sNode); uErr != nil {
				return fmt.Errorf("uncordon woken worker %q (node %q): %w", w.ID, k8sNode, uErr)
			}
		}
	}

	// Step 2: Burst-fork remaining workers from pinned warm Point.
	if need <= 0 {
		return nil
	}
	flattened, pErr := a.ensureSeedPointLocked(ctx)
	if pErr != nil {
		return pErr
	}
	dec.Flattened = flattened
	dec.SeedPointID = a.seedPointID

	type forkRes struct {
		worker *Worker
		err    error
	}
	resCh := make(chan forkRes, need)
	var wg sync.WaitGroup
	for i := 0; i < need; i++ {
		a.nextSeq++
		seq := a.nextSeq
		ptID := a.seedPointID
		diskID := a.seedDiskID
		depth := a.pointDepth
		wg.Add(1)
		go func(seqNum int, pt, srcDisk string, d int) {
			defer wg.Done()
			name := fmt.Sprintf("k3s-%s-%d", a.cfg.PoolName, seqNum)
			placed, fErr := a.cfg.Client.CreateFromPoint(ctx, virtax.CreateFromPointRequest{
				PointID:              pt,
				CopyFromDiskID:       srcDisk,
				CleanupDiskOnFailure: true,
				Name:                 name,
				Labels: map[string]string{
					"virtax.dev/nodepool": a.cfg.PoolName,
					"virtax.dev/role":     "k3s-agent",
				},
				Devices: a.netDevices(),
			})
			if fErr != nil {
				resCh <- forkRes{err: fErr}
				return
			}
			resCh <- forkRes{
				worker: &Worker{
					ID:          name,
					MachineID:   placed.GetId(),
					DiskID:      firstBlockDisk(placed),
					NodeName:    placed.GetOn(),
					K8sNodeName: name,
					State:       StateRunning,
					Depth:       d,
					FromPoint:   pt,
					LastBusyAt:  now,
				},
			}
		}(seq, ptID, diskID, depth)
	}
	wg.Wait()
	close(resCh)

	var firstErr error
	for r := range resCh {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		a.workers[r.worker.ID] = r.worker
		dec.Forked++
		a.stats.TotalForked++
	}
	if firstErr != nil {
		return fmt.Errorf("burst-fork workers: %w", firstErr)
	}
	return nil
}

// SimulatePointDepth advances tracked depth (used when callers capture chained
// worker snapshots and want the next reconcile to flatten proactively).
func (a *Autoscaler) SimulatePointDepth(depth int) {
	a.mu.Lock()
	a.pointDepth = depth
	a.mu.Unlock()
}

func (a *Autoscaler) ensureSeedPointLocked(ctx context.Context) (bool, error) {
	needsFlatten := a.seedPointID != "" && a.pointDepth >= a.cfg.MaxLayerDepth
	if a.seedPointID != "" && !needsFlatten {
		return false, nil
	}

	oldPoint := a.seedPointID
	arch := machinepb.Architecture_ARCHITECTURE_X86_64
	dk, err := a.cfg.Client.Disks.FromImage(ctx, &diskpb.FromImageRequest{
		Image:        a.cfg.AgentImage,
		Architecture: &arch,
		Described: &machinepb.Described{
			Name: strPtr("k3s-" + a.cfg.PoolName + "-seed-root"),
		},
	})
	if err != nil {
		return false, fmt.Errorf("create seed k3s-agent disk: %w", err)
	}
	if !dk.GetReady() {
		if _, err := a.cfg.Client.WaitForDiskReady(ctx, dk.GetId(), a.cfg.PollInterval); err != nil {
			_, _ = a.cfg.Client.Disks.Remove(context.WithoutCancel(ctx), &diskpb.RemoveRequest{Disk: dk.GetId()}, virtax.WithIdempotentCall())
			return false, fmt.Errorf("wait for seed k3s-agent disk %q: %w", dk.GetId(), err)
		}
	}

	var services []*machinepb.UsesService
	if a.cfg.GuestService != "" {
		us := &machinepb.UsesService{Service: a.cfg.GuestService}
		if a.cfg.GuestConfig != "" {
			cfg := a.cfg.GuestConfig
			us.Config = &cfg
		}
		services = append(services, us)
	}

	seed, err := a.cfg.Client.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Oci{
				Oci: &machinepb.FromOci{
					Disk: dk.GetId(),
					Size: &machinepb.Size{Cpus: a.cfg.CPUs, Memory: a.cfg.MemoryBytes},
					Inside: &machinepb.Inside{
						Environment: a.seedEnvironment(),
						Services:    services,
					},
				},
			},
		},
		Devices: a.netDevices(),
		Described: &machinepb.Described{
			Name: strPtr("k3s-" + a.cfg.PoolName + "-seed"),
		},
	})
	if err != nil {
		_, _ = a.cfg.Client.Disks.Remove(context.WithoutCancel(ctx), &diskpb.RemoveRequest{Disk: dk.GetId()})
		return false, fmt.Errorf("create seed k3s-agent VM: %w", err)
	}

	if seed.GetPhase() == machinepb.Phase_PHASE_STOPPED && seed.GetWanted() != machinepb.Phase_PHASE_RUNNING {
		if _, err := a.cfg.Client.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: seed.GetId()}); err != nil {
			_, _ = a.cfg.Client.Machines.Remove(context.WithoutCancel(ctx), &machinecontrolpb.RemoveRequest{Machine: seed.GetId()})
			_, _ = a.cfg.Client.Disks.Remove(context.WithoutCancel(ctx), &diskpb.RemoveRequest{Disk: dk.GetId()})
			return false, fmt.Errorf("start seed k3s-agent VM: %w", err)
		}
	}
	if _, err := a.cfg.Client.WaitForPhase(ctx, seed.GetId(), machinepb.Phase_PHASE_RUNNING, a.cfg.PollInterval); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, _ = a.cfg.Client.Machines.Remove(cleanupCtx, &machinecontrolpb.RemoveRequest{Machine: seed.GetId()})
		_, _ = a.cfg.Client.Disks.Remove(cleanupCtx, &diskpb.RemoveRequest{Disk: dk.GetId()})
		cancel()
		return false, err
	}

	pt, err := a.cfg.Client.CaptureAndPinPoint(ctx, virtax.CaptureAndPinRequest{
		MachineID:    seed.GetId(),
		Name:         "k3s-" + a.cfg.PoolName + "-warm-pt",
		PollInterval: a.cfg.PollInterval,
	})
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, _ = a.cfg.Client.Machines.Remove(cleanupCtx, &machinecontrolpb.RemoveRequest{Machine: seed.GetId()})
		_, _ = a.cfg.Client.Disks.Remove(cleanupCtx, &diskpb.RemoveRequest{Disk: dk.GetId()})
		cancel()
		return false, fmt.Errorf("capture and pin k3s-agent seed point: %w", err)
	}
	// Remove seed VM after capturing pinned Point (disk stays frozen for Point clones).
	_, _ = a.cfg.Client.Machines.Remove(context.WithoutCancel(ctx), &machinecontrolpb.RemoveRequest{Machine: seed.GetId()})

	if oldPoint != "" {
		_, _ = a.cfg.Client.Points.Unpin(context.WithoutCancel(ctx), &pointpb.UnpinRequest{Point: oldPoint})
		a.stats.Flattens++
		a.metrics.FlattensTotal.Inc()
	}

	a.seedPointID = pt.GetId()
	if len(pt.GetDisks()) > 0 {
		a.seedDiskID = pt.GetDisks()[0].GetDisk()
	} else {
		a.seedDiskID = dk.GetId()
	}
	a.pointDepth = 1
	a.stats.SeedCaptures++
	a.metrics.SeedCapturesTotal.Inc()
	return needsFlatten, nil
}

func (a *Autoscaler) partitionWorkersLocked() (running, hibernated []*Worker) {
	for _, w := range a.workers {
		switch w.State {
		case StateRunning:
			running = append(running, w)
		case StateHibernated:
			hibernated = append(hibernated, w)
		}
	}
	// Deterministic ordering: hibernate least-recently-busy first; wake most-recently-busy first.
	sort.Slice(running, func(i, j int) bool {
		if !running[i].LastBusyAt.Equal(running[j].LastBusyAt) {
			return running[i].LastBusyAt.Before(running[j].LastBusyAt)
		}
		return running[i].ID < running[j].ID
	})
	sort.Slice(hibernated, func(i, j int) bool {
		if !hibernated[i].LastBusyAt.Equal(hibernated[j].LastBusyAt) {
			return hibernated[i].LastBusyAt.After(hibernated[j].LastBusyAt)
		}
		return hibernated[i].ID < hibernated[j].ID
	})
	return running, hibernated
}

func (a *Autoscaler) netDevices() []*machinepb.Device {
	if a.cfg.NetworkID == "" {
		return nil
	}
	return []*machinepb.Device{
		{
			Kind: &machinepb.Device_Net{
				Net: &machinepb.NetDevice{Name: "eth0", Network: a.cfg.NetworkID},
			},
		},
	}
}

func firstBlockDisk(placed *clusterpb.Placed) string {
	for _, dev := range placed.GetShape().GetDevices() {
		if b := dev.GetBlock(); b != nil {
			return b.GetDisk()
		}
	}
	return ""
}

func (a *Autoscaler) syncWorkerGaugesLocked() {
	var running, hibernated float64
	for _, w := range a.workers {
		switch w.State {
		case StateRunning:
			running++
		case StateHibernated:
			hibernated++
		}
	}
	a.metrics.WorkersRunning.Set(running)
	a.metrics.WorkersHibernated.Set(hibernated)
}

func (a *Autoscaler) seedEnvironment() *machinepb.Environment {
	if a.cfg.K3SURL == "" && a.cfg.TokenSecretStore == "" {
		return nil
	}
	env := make(map[string]*machinepb.EnvValue, 2)
	if a.cfg.K3SURL != "" {
		env["K3S_URL"] = &machinepb.EnvValue{
			EnvValue: &machinepb.EnvValue_Value{Value: a.cfg.K3SURL},
		}
	}
	if a.cfg.TokenSecretStore != "" && a.cfg.TokenSecretKey != "" {
		// Always inject K3S_TOKEN as write-only EnvValue_Secret (sto_*), never plaintext.
		env["K3S_TOKEN"] = &machinepb.EnvValue{
			EnvValue: &machinepb.EnvValue_Secret{
				Secret: &machinepb.SecretRef{
					Store: a.cfg.TokenSecretStore,
					Name:  a.cfg.TokenSecretKey,
				},
			},
		}
	}
	return &machinepb.Environment{Env: env}
}

func validateSecretRef(store, key string) error {
	if !strings.HasPrefix(store, "sto_") || len(store) <= len("sto_") {
		return fmt.Errorf("nodepool: TokenSecretStore %q must be a Virtax sto_* store ID", store)
	}
	for _, val := range []string{store, key} {
		if strings.Contains(val, "..") || strings.ContainsAny(val, "/\\ \t\r\n\x00") {
			return fmt.Errorf("nodepool: invalid secret reference component %q", val)
		}
	}
	return nil
}

func workerK8sNodeName(w *Worker) string {
	if w.K8sNodeName != "" {
		return w.K8sNodeName
	}
	return w.ID
}

func strPtr(s string) *string { return &s }
