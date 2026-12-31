// Package reaper implements an idle scale-to-zero hibernation reaper for
// Virtax-backed Kubernetes pods.
package reaper

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// HibernateFunc hibernates the backing microVM for podKey and returns an error
// if hibernation fails or was aborted.
type HibernateFunc func(ctx context.Context, podKey, machineID string) error

// StateChangeFunc is invoked after a pod is successfully hibernated.
type StateChangeFunc func(podKey, machineID string)

// Config configures a Reaper.
type Config struct {
	// ScanInterval controls how frequently tracked pods are evaluated.
	ScanInterval time.Duration
	// MaxConcurrent bounds parallel Hibernate calls per scan cycle.
	MaxConcurrent int
	// Hibernate executes the actual machine hibernation (e.g. client.HibernateAndWait).
	Hibernate HibernateFunc
	// OnHibernated is invoked after a successful hibernation to update pod
	// conditions and metrics.
	OnHibernated StateChangeFunc
	// Logger receives structured logs; optional.
	Logger *slog.Logger
	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
}

type trackedPod struct {
	podKey       string
	machineID    string
	timeout      time.Duration
	lastActivity time.Time
	hibernated   bool
	inFlight     bool
	// generation increments on every TouchActivity or UpdateTimeout so a
	// Hibernate finishing after fresh activity does not overwrite active state.
	generation uint64
}

// Reaper monitors running pods annotated with virtax.dev/hibernate-after and
// hibernates idle microVMs safely under concurrent activity updates.
type Reaper struct {
	cfg Config
	sem chan struct{}

	mu   sync.Mutex
	pods map[string]*trackedPod
}

// New constructs a Reaper. Call Run(ctx) in a goroutine to begin scanning.
func New(cfg Config) *Reaper {
	if cfg.ScanInterval <= 0 {
		cfg.ScanInterval = 1 * time.Second
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 8
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Reaper{
		cfg:  cfg,
		sem:  make(chan struct{}, cfg.MaxConcurrent),
		pods: make(map[string]*trackedPod),
	}
}

// Track registers or updates a pod for idle hibernation monitoring.
// Passing timeout <= 0 removes the pod from tracking.
func (r *Reaper) Track(podKey, machineID string, timeout time.Duration) {
	if podKey == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if timeout <= 0 || machineID == "" {
		delete(r.pods, podKey)
		return
	}
	now := r.cfg.Now()
	if p, ok := r.pods[podKey]; ok {
		p.machineID = machineID
		p.timeout = timeout
		p.lastActivity = now
		p.hibernated = false
		p.generation++
		return
	}
	r.pods[podKey] = &trackedPod{
		podKey:       podKey,
		machineID:    machineID,
		timeout:      timeout,
		lastActivity: now,
	}
}

// Untrack stops monitoring podKey (e.g. when the pod is deleted).
func (r *Reaper) Untrack(podKey string) {
	r.mu.Lock()
	delete(r.pods, podKey)
	r.mu.Unlock()
}

// TouchActivity resets the idle timer for podKey and marks it awake if it was
// previously hibernated. Safe to call concurrently from ingress/exec/log/wake paths.
func (r *Reaper) TouchActivity(podKey string) {
	r.mu.Lock()
	if p, ok := r.pods[podKey]; ok {
		p.lastActivity = r.cfg.Now()
		p.hibernated = false
		p.generation++
	}
	r.mu.Unlock()
}

// MarkHibernated marks podKey as already hibernated (e.g. observed via cluster events).
func (r *Reaper) MarkHibernated(podKey string) {
	r.mu.Lock()
	if p, ok := r.pods[podKey]; ok {
		p.hibernated = true
		p.inFlight = false
	}
	r.mu.Unlock()
}

// IsHibernated reports whether podKey is currently tracked as hibernated.
func (r *Reaper) IsHibernated(podKey string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pods[podKey]
	return ok && p.hibernated
}

// TrackedCount returns the number of monitored pods.
func (r *Reaper) TrackedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pods)
}

// Run executes periodic idle scans until ctx is canceled and waits for any
// in-flight hibernation attempts spawned during the final scan to return.
func (r *Reaper) Run(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.ScanInterval)
	defer ticker.Stop()
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.scanAsync(ctx, &wg)
		}
	}
}

// ScanOnce runs a single synchronous idle scan (useful in deterministic tests
// and graceful maintenance sweeps).
func (r *Reaper) ScanOnce(ctx context.Context) int {
	var wg sync.WaitGroup
	n := r.scanAsync(ctx, &wg)
	wg.Wait()
	return n
}

func (r *Reaper) scanAsync(ctx context.Context, wg *sync.WaitGroup) int {
	if r.cfg.Hibernate == nil {
		return 0
	}
	now := r.cfg.Now()
	type candidate struct {
		podKey     string
		machineID  string
		generation uint64
	}

	var due []candidate
	r.mu.Lock()
	for _, p := range r.pods {
		if p.hibernated || p.inFlight {
			continue
		}
		if now.Sub(p.lastActivity) >= p.timeout {
			p.inFlight = true
			due = append(due, candidate{
				podKey:     p.podKey,
				machineID:  p.machineID,
				generation: p.generation,
			})
		}
	}
	r.mu.Unlock()

	for _, cand := range due {
		cand := cand
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case r.sem <- struct{}{}:
				defer func() { <-r.sem }()
			case <-ctx.Done():
				r.clearInFlight(cand.podKey, cand.generation)
				return
			}

			err := r.cfg.Hibernate(ctx, cand.podKey, cand.machineID)

			var notify bool
			r.mu.Lock()
			if p, ok := r.pods[cand.podKey]; ok {
				p.inFlight = false
				if err == nil && p.generation == cand.generation {
					p.hibernated = true
					notify = true
				}
			}
			r.mu.Unlock()

			if err != nil {
				r.cfg.Logger.Warn("idle hibernate failed",
					slog.String("pod", cand.podKey),
					slog.String("machine_id", cand.machineID),
					slog.Any("error", err),
				)
				return
			}
			if notify && r.cfg.OnHibernated != nil {
				r.cfg.OnHibernated(cand.podKey, cand.machineID)
			}
		}()
	}
	return len(due)
}

func (r *Reaper) clearInFlight(podKey string, gen uint64) {
	r.mu.Lock()
	if p, ok := r.pods[podKey]; ok && p.generation == gen {
		p.inFlight = false
	}
	r.mu.Unlock()
}
