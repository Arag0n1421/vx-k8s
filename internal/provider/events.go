package provider

import (
	"context"
	"log/slog"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
)

// NotifyPods registers callback for asynchronous event-driven pod status
// updates via Virtax Cluster.Events with Raft-index cursor resume and a safety
// reconciliation ticker. NotifyPods never blocks the caller.
func (p *Provider) NotifyPods(ctx context.Context, cb func(*corev1.Pod)) {
	p.mu.Lock()
	p.notifyPod = cb
	p.mu.Unlock()

	if !p.watchStarted.CompareAndSwap(false, true) {
		return
	}

	// Start bounded worker pool so slow status callbacks cannot stall gRPC Recv.
	for i := 0; i < p.cfg.EventWorkers; i++ {
		p.watchWG.Add(1)
		go func() {
			defer p.watchWG.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case task := <-p.evQueue:
					p.applyMachineEvent(ctx, task.machineID, task.ev)
				}
			}
		}()
	}

	// Event stream watcher with monotonic Raft cursor and reconnect metrics.
	p.watchWG.Add(1)
	go func() {
		defer p.watchWG.Done()
		_ = p.client.WatchClusterEvents(ctx, virtax.WatchOptions{
			After: p.getLastEventAt(),
			OnReconnect: func(after uint64, attempt int, err error) {
				p.metrics.EventStreamReconnects.Inc()
				p.logger.Debug("virtax cluster event stream reconnecting",
					slog.Uint64("after", after),
					slog.Int("attempt", attempt),
					slog.Any("error", err),
				)
				p.triggerReconcile()
			},
			OnGap: func(expected, got uint64) {
				p.logger.Warn("virtax cluster event index gap detected; reconciling",
					slog.Uint64("expected", expected),
					slog.Uint64("got", got),
				)
				p.triggerReconcile()
			},
		}, func(ev *clustercontrolpb.Event) error {
			p.setLastEventAt(ev.GetAt())
			mID := eventMachineID(ev)
			if mID == "" {
				return nil
			}
			select {
			case p.evQueue <- podEventTask{machineID: mID, ev: ev}:
			default:
				p.logger.Warn("event worker queue saturated; scheduling full reconcile", slog.String("machine_id", mID))
				p.triggerReconcile()
			}
			return nil
		})
	}()

	// Periodic safety reconciliation ticker + coalesced on-demand reconcile signal.
	p.watchWG.Add(1)
	go func() {
		defer p.watchWG.Done()
		defer p.stopAllLivenessProbes()
		ticker := time.NewTicker(p.recInt)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.reconcileCh:
				p.reconcileAll(ctx)
			case <-ticker.C:
				p.reconcileAll(ctx)
			}
		}
	}()
}

func (p *Provider) triggerReconcile() {
	select {
	case p.reconcileCh <- struct{}{}:
	default:
	}
}

func (p *Provider) applyMachineEvent(_ context.Context, machineID string, ev *clustercontrolpb.Event) {
	p.mu.Lock()
	key, ok := p.machineToPod[machineID]
	if !ok {
		p.mu.Unlock()
		return
	}
	rec, ok := p.pods[key]
	if !ok {
		p.mu.Unlock()
		return
	}
	if rec.deleting {
		if _, isRemoved := ev.GetWhat().(*clustercontrolpb.Event_MachineRemoved); !isRemoved {
			p.mu.Unlock()
			return
		}
	}

	var (
		changed       bool
		needReconcile bool
		stopProbes    bool
		resumeProbes  bool
	)
	switch w := ev.GetWhat().(type) {
	case *clustercontrolpb.Event_MachinePhase:
		switch w.MachinePhase.GetTo() {
		case machinepb.Phase_PHASE_HIBERNATED:
			rec.hibernated = true
			rec.pod.Status = buildPodStatusLocked(rec)
			p.reaper.MarkHibernated(key)
			stopProbes = true
			changed = true
		case machinepb.Phase_PHASE_RUNNING:
			rec.hibernated = false
			rec.pod.Status = buildPodStatusLocked(rec)
			p.reaper.TouchActivity(key)
			resumeProbes = true
			changed = true
		case machinepb.Phase_PHASE_STOPPED:
			if rec.restarting {
				break
			}
			rec.hibernated = false
			stopProbes = true
			needReconcile = true
		}
	case *clustercontrolpb.Event_MachineMoved:
		rec.workerNode = w.MachineMoved.GetTo()
		if rec.pod.Labels == nil {
			rec.pod.Labels = make(map[string]string)
		}
		rec.pod.Labels[LabelWorkerNode] = rec.workerNode
		changed = true
	case *clustercontrolpb.Event_MachineCalledOff:
		if rec.pod.Annotations == nil {
			rec.pod.Annotations = make(map[string]string)
		}
		rec.pod.Annotations[annotations.Prefix+"last-called-off"] = w.MachineCalledOff.GetDoing().String() + ": " + w.MachineCalledOff.GetWhy()
		changed = true
	case *clustercontrolpb.Event_PointFailed:
		if rec.pod.Annotations == nil {
			rec.pod.Annotations = make(map[string]string)
		}
		rec.pod.Annotations[annotations.Prefix+"last-point-error"] = w.PointFailed.GetPoint() + ": " + w.PointFailed.GetWhy()
		changed = true
	case *clustercontrolpb.Event_MachineRemoved:
		if rec.probeCancel != nil {
			rec.probeCancel()
			rec.probeCancel = nil
		}
		delete(p.machineToPod, machineID)
		delete(p.pods, key)
		p.reaper.Untrack(key)
		p.cache.RemoveMachine(machineID)
		rec.pod.Status = terminatedPodStatus(rec.pod, "MachineRemoved", 0)
		changed = true
	}

	var snapshot *corev1.Pod
	var cancelFn func()
	if stopProbes && rec.probeCancel != nil {
		cancelFn = rec.probeCancel
		rec.probeCancel = nil
	}
	cb := p.notifyPod
	if changed {
		p.updatePodGaugesLocked()
		snapshot = rec.pod.DeepCopy()
	}
	p.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}
	if resumeProbes {
		p.startLivenessProbes(key)
	}
	if needReconcile {
		p.triggerReconcile()
	}
	if changed && cb != nil {
		cb(snapshot)
	}
}

func (p *Provider) applyPlacedState(mc *clusterpb.Placed) {
	if mc == nil {
		return
	}
	machineID := mc.GetId()
	p.mu.Lock()
	key, ok := p.machineToPod[machineID]
	if !ok {
		p.mu.Unlock()
		return
	}
	rec, ok := p.pods[key]
	if !ok || rec.deleting {
		p.mu.Unlock()
		return
	}

	var (
		changed      bool
		stopProbes   bool
		resumeProbes bool
	)
	if node := mc.GetOn(); node != "" && node != rec.workerNode {
		rec.workerNode = node
		if rec.pod.Labels == nil {
			rec.pod.Labels = make(map[string]string)
		}
		rec.pod.Labels[LabelWorkerNode] = node
		changed = true
	}
	if ip := extractMachineIP(mc); ip != "" && ip != rec.podIP {
		rec.podIP = ip
		changed = true
	}

	switch mc.GetPhase() {
	case machinepb.Phase_PHASE_HIBERNATED:
		rec.hibernated = true
		rec.pod.Status = buildPodStatusLocked(rec)
		p.reaper.MarkHibernated(key)
		stopProbes = true
		changed = true
	case machinepb.Phase_PHASE_RUNNING:
		rec.hibernated = false
		rec.pod.Status = buildPodStatusLocked(rec)
		resumeProbes = true
		changed = true
	case machinepb.Phase_PHASE_STOPPED:
		if rec.restarting {
			break
		}
		rec.hibernated = false
		rec.pod.Status = terminatedPodStatusFromPlaced(rec.pod, mc, "MachineStopped")
		if len(rec.initStatuses) > 0 {
			rec.pod.Status.InitContainerStatuses = rec.initStatuses
		}
		p.reaper.Untrack(key)
		stopProbes = true
		changed = true
	}

	var snapshot *corev1.Pod
	var cancelFn func()
	if stopProbes && rec.probeCancel != nil {
		cancelFn = rec.probeCancel
		rec.probeCancel = nil
	}
	cb := p.notifyPod
	if changed {
		p.updatePodGaugesLocked()
		snapshot = rec.pod.DeepCopy()
	}
	p.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}
	if resumeProbes {
		p.startLivenessProbes(key)
	}
	if changed && cb != nil {
		cb(snapshot)
	}
}

func (p *Provider) reconcileAll(ctx context.Context) {
	p.mu.RLock()
	ids := make([]string, 0, len(p.machineToPod))
	for mID := range p.machineToPod {
		ids = append(ids, mID)
	}
	p.mu.RUnlock()
	for _, mID := range ids {
		p.reconcileMachine(ctx, mID)
	}
}

func (p *Provider) reconcileMachine(ctx context.Context, machineID string) {
	mc, err := p.client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
	if err != nil {
		if virtax.IsNotFound(err) {
			p.applyMachineEvent(ctx, machineID, &clustercontrolpb.Event{
				What: &clustercontrolpb.Event_MachineRemoved{
					MachineRemoved: &clustercontrolpb.MachineRemoved{Machine: machineID},
				},
			})
		}
		return
	}
	p.applyPlacedState(mc)
}

func (p *Provider) markPodHibernated(key string, hibernated bool) {
	p.mu.Lock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting {
		p.mu.Unlock()
		return
	}
	rec.hibernated = hibernated
	var cancelFn func()
	if hibernated && rec.probeCancel != nil {
		cancelFn = rec.probeCancel
		rec.probeCancel = nil
	}
	rec.pod.Status = buildPodStatusLocked(rec)
	p.updatePodGaugesLocked()
	snapshot := rec.pod.DeepCopy()
	cb := p.notifyPod
	p.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	} else if !hibernated {
		p.startLivenessProbes(key)
	}
	if cb != nil {
		cb(snapshot)
	}
}

func (p *Provider) updatePodGaugesLocked() {
	var active, hib float64
	for _, rec := range p.pods {
		if rec.hibernated {
			hib++
		} else {
			active++
		}
	}
	p.metrics.ActivePods.Set(active)
	p.metrics.HibernatedPods.Set(hib)
}

type podSnapshot struct {
	machineID  string
	hibernated bool
}

func (p *Provider) lookupRecord(key string) (podSnapshot, error) {
	p.mu.RLock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting {
		p.mu.RUnlock()
		return podSnapshot{}, errdefs.NotFoundf("pod %s not found", key)
	}
	snap := podSnapshot{
		machineID:  rec.machineID,
		hibernated: rec.hibernated,
	}
	p.mu.RUnlock()
	return snap, nil
}

func (p *Provider) getLastEventAt() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.lastEventAt
}

func (p *Provider) setLastEventAt(at uint64) {
	p.mu.Lock()
	if at > p.lastEventAt {
		p.lastEventAt = at
	}
	p.mu.Unlock()
}

func eventMachineID(ev *clustercontrolpb.Event) string {
	switch w := ev.GetWhat().(type) {
	case *clustercontrolpb.Event_MachinePhase:
		return w.MachinePhase.GetMachine()
	case *clustercontrolpb.Event_MachineMoved:
		return w.MachineMoved.GetMachine()
	case *clustercontrolpb.Event_MachineRemoved:
		return w.MachineRemoved.GetMachine()
	case *clustercontrolpb.Event_MachineCalledOff:
		return w.MachineCalledOff.GetMachine()
	case *clustercontrolpb.Event_PointFailed:
		return w.PointFailed.GetOf()
	default:
		return ""
	}
}
