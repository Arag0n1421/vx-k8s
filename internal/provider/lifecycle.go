package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/pointcache"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreatePod boots or sub-second-clones a Virtax microVM for pod, attaches the
// vx-k8s-guest service (unless disabled), resolves ConfigMap/Secret/Downward
// API environment variables and sto_* secret refs, provisions EmptyDir data
// disks, projects mounted ConfigMap/Secret files via Fs.Write, and applies
// per-pod network and eBPF egress policy.
func (p *Provider) CreatePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return errdefs.InvalidInput("pod must not be nil")
	}
	if len(pod.Spec.Containers) == 0 {
		return errdefs.InvalidInput("pod must declare at least one container")
	}

	spec, err := annotations.Parse(pod.Annotations)
	if err != nil {
		return errdefs.AsInvalidInput(err)
	}
	netDevices, err := p.resolvePodNetworkDevices(spec)
	if err != nil {
		return err
	}

	key := podKey(pod.Namespace, pod.Name)
	var cs *createState
	for {
		p.mu.Lock()
		if existing, exists := p.pods[key]; exists {
			if !existing.deleting {
				p.mu.Unlock()
				return nil
			}
			delDone := existing.deleteDone
			p.mu.Unlock()
			if delDone == nil {
				return fmt.Errorf("pod %s is terminating pending retry cleanup", key)
			}
			select {
			case <-delDone:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if existing, busy := p.inFlightCreate[key]; busy {
			p.mu.Unlock()
			select {
			case <-existing.done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		cs = &createState{done: make(chan struct{})}
		p.inFlightCreate[key] = cs
		p.mu.Unlock()
		break
	}
	defer func() {
		p.mu.Lock()
		delete(p.inFlightCreate, key)
		close(cs.done)
		p.mu.Unlock()
	}()

	container := pod.Spec.Containers[0]
	tplIn := extractTemplateInput(container)
	tplKey := spec.TemplateKey
	if tplKey == "" {
		tplKey = annotations.ComputeTemplateKey(tplIn)
	}

	envValues, err := p.resolveContainerEnv(pod, container)
	if err != nil {
		return err
	}
	sidecars, sidecarSpecs, err := p.extractSidecarSpecs(pod)
	if err != nil {
		return err
	}
	guestSvcCfg, err := p.buildGuestServiceConfig(pod, sidecarSpecs)
	if err != nil {
		return err
	}

	labels := podResourceLabels(pod)
	var initStatuses []corev1.ContainerStatus
	if len(pod.Spec.InitContainers) > 0 {
		var initErr error
		initStatuses, initErr = p.runInitContainers(ctx, pod, labels)
		if initErr != nil {
			podCopy := pod.DeepCopy()
			podCopy.Status = failedInitPodStatus(podCopy, initStatuses, initErr.Error())
			p.mu.Lock()
			if !cs.canceled {
				p.pods[key] = &podRecord{
					key:          key,
					pod:          podCopy,
					templateKey:  tplKey,
					bootMode:     "cold",
					initStatuses: initStatuses,
				}
			}
			cb := p.notifyPod
			snap := podCopy.DeepCopy()
			p.mu.Unlock()
			if cb != nil && !cs.canceled {
				cb(snap)
			}
			return initErr
		}
	}

	// Pre-resolve ConfigMap/Secret volume files so missing required refs fail
	// before creating any Virtax disks or microVMs.
	projectedFiles, err := p.collectProjectedFiles(pod)
	if err != nil {
		return err
	}

	extraDevices, extraDiskIDs, err := p.provisionEmptyDirDisks(ctx, pod, labels)
	if err != nil {
		return err
	}
	allDevices := make([]*machinepb.Device, 0, len(netDevices)+len(extraDevices))
	allDevices = append(allDevices, netDevices...)
	allDevices = append(allDevices, extraDevices...)

	start := time.Now()
	var (
		placed          *clusterpb.Placed
		bootDiskID      string
		sourcePointID   string
		capturedPointID string
		bootMode        string
		depth           int
		attachedExtra   bool
		leaderProbed    bool
	)

	switch {
	case spec.PointID != "":
		placed, bootDiskID, depth, err = p.cloneFromExplicitPoint(ctx, pod, spec.PointID, labels, allDevices)
		if err != nil {
			p.cleanupDisksBestEffort(extraDiskIDs)
			return err
		}
		sourcePointID = spec.PointID
		bootMode = "point_clone"
		attachedExtra = true

	case spec.ForkFromRef() != "":
		placed, bootDiskID, sourcePointID, depth, bootMode, err = p.cloneFromPod(ctx, pod, spec, tplKey, tplIn, labels, netDevices, allDevices)
		if err != nil {
			p.cleanupDisksBestEffort(extraDiskIDs)
			return err
		}
		attachedExtra = true

	default:
		if cached, hit := p.cache.Get(tplKey); hit {
			p.metrics.PointCacheHits.Inc()
			placed, bootDiskID, depth, err = p.cloneFromCachedEntry(ctx, pod, cached, spec.MaxLayerDepth, tplKey, tplIn, labels, netDevices, allDevices)
			if err != nil {
				p.cleanupDisksBestEffort(extraDiskIDs)
				return err
			}
			sourcePointID = cached.PointID
			bootMode = "point_clone"
			attachedExtra = true
		} else if spec.CheckpointOnReady {
			// Single-flight warm-Point capture: concurrent replicas of the same
			// template trigger exactly 1 cold OCI boot + CaptureAndPinPoint.
			// Keep pod-specific EmptyDir disks out of the shared Point; plug
			// them onto the leader VM after capture completes.
			var (
				becameLeader bool
				leaderPlaced *clusterpb.Placed
				leaderDiskID string
			)
			entry, cacheHit, gErr := p.cache.GetOrCapture(ctx, tplKey, func(capCtx context.Context) (pointcache.Entry, error) {
				becameLeader = true
				p.metrics.PointCacheMisses.Inc()
				m, dID, bootErr := p.bootColdOCIWithOptions(capCtx, pod, tplIn, labels, coldBootOptions{
					devices:      netDevices,
					envValues:    envValues,
					guestSvcCfg:  guestSvcCfg,
					allowStopped: false,
				})
				if bootErr != nil {
					return pointcache.Entry{}, bootErr
				}
				// Gate warm-Point capture strictly on StartupProbe and
				// ReadinessProbe (if declared) so cloned replicas inherit a
				// genuinely warmed, ready app instead of cold t=0 PID 1.
				// NOTE: Leader probes execute before pod-specific ConfigMap/
				// Secret Fs.Write projection so pod secrets never leak into
				// shared Points; workloads whose readiness depends on pod-
				// specific mounted secrets should omit checkpoint-on-ready or
				// check non-secret template readiness in StartupProbe.
				if pErr := p.runStartupAndReadinessProbes(capCtx, m.GetId(), extractMachineIP(m), container, true); pErr != nil {
					p.cleanupMachineBestEffort(m.GetId(), dID)
					return pointcache.Entry{}, fmt.Errorf("leader readiness gate before point capture: %w", pErr)
				}
				pt, capErr := p.client.CaptureAndPinPoint(capCtx, virtax.CaptureAndPinRequest{
					MachineID:    m.GetId(),
					Name:         podResourceName(pod) + "-pt",
					Labels:       labels,
					PollInterval: p.pollInt,
				})
				if capErr != nil {
					p.cleanupMachineBestEffort(m.GetId(), dID)
					return pointcache.Entry{}, capErr
				}
				leaderPlaced = m
				leaderDiskID = dID
				return pointcache.Entry{
					Key:      tplKey,
					PointID:  pt.GetId(),
					DiskID:   firstPointDisk(pt, dID),
					Depth:    1,
					PinnedOn: pt.GetPinned().GetOn(),
				}, nil
			})
			if gErr != nil {
				p.cleanupDisksBestEffort(extraDiskIDs)
				return gErr
			}
			if cacheHit {
				p.metrics.PointCacheHits.Inc()
			}
			if becameLeader {
				placed = leaderPlaced
				bootDiskID = leaderDiskID
				capturedPointID = entry.PointID
				depth = 0
				bootMode = "cold"
				leaderProbed = true
			} else {
				placed, bootDiskID, depth, err = p.cloneFromCachedEntry(ctx, pod, entry, spec.MaxLayerDepth, tplKey, tplIn, labels, netDevices, allDevices)
				if err != nil {
					p.cleanupDisksBestEffort(extraDiskIDs)
					return err
				}
				sourcePointID = entry.PointID
				bootMode = "point_clone"
				attachedExtra = true
			}
		} else {
			p.metrics.PointCacheMisses.Inc()
			placed, bootDiskID, err = p.bootColdOCIWithOptions(ctx, pod, tplIn, labels, coldBootOptions{
				devices:     allDevices,
				envValues:   envValues,
				guestSvcCfg: guestSvcCfg,
			})
			if err != nil {
				p.cleanupDisksBestEffort(extraDiskIDs)
				return err
			}
			bootMode = "cold"
			depth = 0
			attachedExtra = true
		}
	}

	if !attachedExtra && len(extraDevices) > 0 {
		for _, dev := range extraDevices {
			updated, plugErr := p.client.Machines.Plug(ctx, &machinecontrolpb.PlugRequest{
				Machine: placed.GetId(),
				Device:  dev,
			})
			if plugErr != nil {
				p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
				return fmt.Errorf("plug EmptyDir disk %q onto machine %q: %w", dev.GetBlock().GetName(), placed.GetId(), plugErr)
			}
			if updated != nil {
				placed = updated
			}
		}
	}

	// Project ConfigMap/Secret files strictly after the machine reaches
	// PHASE_RUNNING (and after warm-Point capture so pod-specific secrets never
	// leak into shared templates).
	if len(projectedFiles) > 0 {
		if err := p.writeProjectedFiles(ctx, placed.GetId(), projectedFiles); err != nil {
			p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
			return err
		}
	}

	// Launch secondary sidecar containers per-pod after capture/clone so
	// pod-specific sidecar env and projected files remain isolated per replica.
	if len(sidecars) > 0 {
		if err := p.launchSidecars(ctx, placed.GetId(), sidecars); err != nil {
			p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
			return err
		}
	}

	podIP := extractMachineIP(placed)
	containerReady := make(map[string]bool, len(pod.Spec.Containers))
	for _, c := range pod.Spec.Containers {
		containerReady[c.Name] = true
	}
	if !leaderProbed {
		if bootMode == "cold" && container.StartupProbe != nil {
			if err := p.runStartupAndReadinessProbes(ctx, placed.GetId(), podIP, container, true); err != nil {
				p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
				return err
			}
		} else if container.ReadinessProbe != nil {
			if err := p.runStartupAndReadinessProbes(ctx, placed.GetId(), podIP, container, false); err != nil {
				if ctx.Err() != nil {
					p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
					return ctx.Err()
				}
				containerReady[container.Name] = false
			}
		}
	}
	for _, sc := range pod.Spec.Containers[1:] {
		if sc.StartupProbe == nil && sc.ReadinessProbe == nil {
			continue
		}
		if err := p.runStartupAndReadinessProbes(ctx, placed.GetId(), podIP, sc, true); err != nil {
			if ctx.Err() != nil {
				p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
				return ctx.Err()
			}
			containerReady[sc.Name] = false
		}
	}

	elapsed := time.Since(start)
	p.metrics.PodBootSeconds.WithLabelValues(bootMode).Observe(elapsed.Seconds())
	if bootMode == "point_clone" {
		p.metrics.PointCloneSeconds.Observe(elapsed.Seconds())
	}
	p.cache.RecordMachineDepth(placed.GetId(), depth)

	hostID, err := p.ensureExposedHost(ctx, pod, spec, placed, key, labels)
	if err != nil {
		p.cleanupCreatedResourcesBestEffort("", placed.GetId(), bootDiskID, extraDiskIDs)
		return err
	}

	podCopy := pod.DeepCopy()
	if podCopy.Labels == nil {
		podCopy.Labels = make(map[string]string)
	}
	podCopy.Labels[LabelMachineID] = placed.GetId()
	podCopy.Labels[LabelBootMode] = bootMode
	podCopy.Labels[LabelWorkerNode] = placed.GetOn()

	rec := &podRecord{
		key:             key,
		pod:             podCopy,
		machineID:       placed.GetId(),
		bootDiskID:      bootDiskID,
		extraDiskIDs:    extraDiskIDs,
		hostID:          hostID,
		exposeHost:      spec.ExposeHost,
		pointID:         sourcePointID,
		capturedPointID: capturedPointID,
		templateKey:     tplKey,
		templateInput:   tplIn,
		bootMode:        bootMode,
		workerNode:      placed.GetOn(),
		podIP:           podIP,
		depth:           depth,
		lastMoveTarget:  spec.LiveMoveTarget,
		initStatuses:    initStatuses,
		sidecars:        sidecars,
		containerReady:  containerReady,
		restartCounts:   make(map[string]int32, len(pod.Spec.Containers)),
	}
	rec.pod.Status = buildPodStatusLocked(rec)

	p.mu.Lock()
	if cs.canceled {
		p.mu.Unlock()
		p.cleanupCreatedResourcesBestEffort(hostID, placed.GetId(), bootDiskID, extraDiskIDs)
		return nil
	}
	if spec.ExposeHost != "" {
		if conflictOwner := p.findExposeHostOwnerLocked(spec.ExposeHost, key); conflictOwner != "" {
			p.mu.Unlock()
			p.cleanupCreatedResourcesBestEffort(hostID, placed.GetId(), bootDiskID, extraDiskIDs)
			return errdefs.InvalidInputf("expose-host %q is already claimed by pod %s", spec.ExposeHost, conflictOwner)
		}
	}
	p.pods[key] = rec
	p.machineToPod[placed.GetId()] = key
	snapshot := rec.pod.DeepCopy()
	p.updatePodGaugesLocked()
	cb := p.notifyPod
	p.mu.Unlock()

	if spec.HasHibernateAfter {
		p.mu.RLock()
		stillActive := false
		if cur, ok := p.pods[key]; ok && !cur.deleting && cur.machineID == placed.GetId() {
			stillActive = true
		}
		p.mu.RUnlock()
		if stillActive {
			p.reaper.Track(key, placed.GetId(), spec.HibernateAfter)
		}
	}
	p.startLivenessProbes(key)

	if cb != nil {
		cb(snapshot)
	}
	return nil
}

// UpdatePod applies dynamic annotation updates (virtax.dev/live-move,
// virtax.dev/egress, and virtax.dev/hibernate-after) to an existing pod.
func (p *Provider) UpdatePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return errdefs.InvalidInput("pod must not be nil")
	}
	spec, err := annotations.Parse(pod.Annotations)
	if err != nil {
		return errdefs.AsInvalidInput(err)
	}

	key := podKey(pod.Namespace, pod.Name)
	p.mu.RLock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting {
		p.mu.RUnlock()
		return errdefs.NotFoundf("pod %s not found", key)
	}
	p.mu.RUnlock()

	// Serialize concurrent UpdatePod operations (e.g. live-move) per pod so a
	// duplicate live-move sees the updated node and becomes a safe no-op.
	rec.moveMu.Lock()
	defer rec.moveMu.Unlock()

	p.mu.RLock()
	cur, ok := p.pods[key]
	if !ok || cur != rec || cur.deleting {
		p.mu.RUnlock()
		return errdefs.NotFoundf("pod %s not found", key)
	}
	machineID := cur.machineID
	currentNode := cur.workerNode
	lastTarget := cur.lastMoveTarget
	wasHibernated := cur.hibernated
	p.mu.RUnlock()

	if spec.HasEgress {
		if err := p.applyLiveEgress(ctx, machineID, spec); err != nil {
			return fmt.Errorf("update egress for pod %s: %w", key, err)
		}
	}

	var (
		moved   bool
		newNode string
		pauseMs int64
		moveErr error
	)
	if spec.LiveMoveTarget != "" && spec.LiveMoveTarget != lastTarget && spec.LiveMoveTarget != currentNode {
		// Prevent the idle reaper from hibernating the pod right as we migrate.
		p.reaper.TouchActivity(key)
		if wasHibernated {
			if _, wErr := p.client.WakeAndWait(ctx, machineID, p.pollInt); wErr != nil {
				return fmt.Errorf("wake hibernated pod %s before live move: %w", key, wErr)
			}
			p.markPodHibernated(key, false)
		}

		res, err := p.client.LiveMoveAndMeasure(ctx, machineID, spec.LiveMoveTarget, 0)
		if err != nil && virtax.IsPreconditionFailed(err) {
			// Handle the race where hibernation completed just before Move arrived.
			if curMc, gErr := p.client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID}); gErr == nil && curMc.GetPhase() == machinepb.Phase_PHASE_HIBERNATED {
				if _, wErr := p.client.WakeAndWait(ctx, machineID, p.pollInt); wErr != nil {
					return fmt.Errorf("wake hibernated pod %s after move precondition: %w", key, wErr)
				}
				p.markPodHibernated(key, false)
				res, err = p.client.LiveMoveAndMeasure(ctx, machineID, spec.LiveMoveTarget, 0)
			}
		}
		if err != nil {
			// Reconcile authoritative node in case Move committed just as ctx expired.
			checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			curMc, gErr := p.client.Machines.Get(checkCtx, &machinecontrolpb.GetRequest{Machine: machineID})
			cancel()
			if gErr == nil && curMc.GetOn() == spec.LiveMoveTarget {
				moved = true
				newNode = curMc.GetOn()
			} else {
				moveErr = err
				if gErr == nil && curMc.GetOn() != "" && curMc.GetOn() != currentNode {
					p.mu.Lock()
					if c2, still := p.pods[key]; still && c2 == rec && !c2.deleting {
						c2.workerNode = curMc.GetOn()
						if c2.pod.Labels == nil {
							c2.pod.Labels = make(map[string]string)
						}
						c2.pod.Labels[LabelWorkerNode] = curMc.GetOn()
					}
					p.mu.Unlock()
				}
			}
		} else {
			moved = true
			newNode = res.ToNode
			pauseMs = res.PauseDuration.Milliseconds()
			p.metrics.LiveMovePauseSeconds.Observe(res.PauseDuration.Seconds())
		}
	}
	if moveErr != nil {
		return fmt.Errorf("live move pod %s to %s: %w", key, spec.LiveMoveTarget, moveErr)
	}

	p.mu.Lock()
	cur, ok = p.pods[key]
	if !ok || cur != rec || cur.deleting {
		p.mu.Unlock()
		return errdefs.NotFoundf("pod %s not found", key)
	}
	if cur.pod.Annotations == nil {
		cur.pod.Annotations = make(map[string]string)
	}
	for k, v := range pod.Annotations {
		if strings.HasPrefix(k, annotations.Prefix) && !isControllerOwnedAnnotation(k) {
			cur.pod.Annotations[k] = v
		}
	}
	if moved {
		cur.workerNode = newNode
		cur.lastMoveTarget = spec.LiveMoveTarget
		if cur.pod.Labels == nil {
			cur.pod.Labels = make(map[string]string)
		}
		cur.pod.Labels[LabelWorkerNode] = newNode
		cur.pod.Annotations[annotations.LastMovePauseMs] = strconv.FormatInt(pauseMs, 10)
	}
	if spec.HasHibernateAfter {
		p.reaper.Track(key, machineID, spec.HibernateAfter)
	} else {
		p.reaper.Untrack(key)
	}
	snapshot := cur.pod.DeepCopy()
	cb := p.notifyPod
	p.mu.Unlock()

	if cb != nil {
		cb(snapshot)
	}
	return nil
}

// DeletePod idempotently tears down a pod's backing Virtax machine, exposed
// Host, writable boot disk (if unfrozen), and any provisioned EmptyDir data
// disks, then emits a terminal pod status.
func (p *Provider) DeletePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return errdefs.InvalidInput("pod must not be nil")
	}
	key := podKey(pod.Namespace, pod.Name)

	p.mu.Lock()
	cs, creating := p.inFlightCreate[key]
	if creating {
		cs.canceled = true
	}
	p.mu.Unlock()
	if creating {
		select {
		case <-cs.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	p.reaper.Untrack(key)
	p.stopLivenessProbes(key)

	p.mu.Lock()
	rec, ok := p.pods[key]
	if ok {
		rec.deleting = true
		if rec.deleteDone == nil {
			rec.deleteDone = make(chan struct{})
		}
	}
	cb := p.notifyPod
	p.mu.Unlock()

	if !ok {
		return nil
	}
	defer func() {
		p.mu.Lock()
		if rec.deleteDone != nil {
			close(rec.deleteDone)
			rec.deleteDone = nil
		}
		p.mu.Unlock()
	}()

	if rec.hostID != "" {
		if _, err := p.client.Hosts.Remove(ctx, &hostpb.RemoveRequest{Host: rec.hostID}, virtax.WithIdempotentCall()); err != nil && !virtax.IsNotFound(err) {
			p.logger.Warn("failed to remove virtax host during DeletePod",
				slog.String("pod", key), slog.String("host_id", rec.hostID), slog.Any("error", err))
		}
	}

	// Intentionally leave Machines.Remove without automatic retry so a transient
	// failure retains rec (deleting=true) and surfaces to Virtual Kubelet retry.
	// Live Virtax clusters refuse Machines.Remove on running/hibernated machines
	// (FailedPrecondition); stop and wait for PHASE_STOPPED first when needed.
	if rec.machineID != "" {
		_, err := p.client.Machines.Remove(ctx, &machinecontrolpb.RemoveRequest{Machine: rec.machineID})
		if err != nil && virtax.IsPreconditionFailed(err) {
			_, _ = p.client.Machines.Stop(ctx, &machinecontrolpb.StopRequest{Machine: rec.machineID})
			_, _ = p.client.WaitForPhase(ctx, rec.machineID, machinepb.Phase_PHASE_STOPPED, p.pollInt)
			_, err = p.client.Machines.Remove(ctx, &machinecontrolpb.RemoveRequest{Machine: rec.machineID})
		}
		if err != nil && !virtax.IsNotFound(err) {
			return fmt.Errorf("remove machine %q for pod %s: %w", rec.machineID, key, err)
		}
		p.cache.RemoveMachine(rec.machineID)
	}

	if rec.bootDiskID != "" {
		if _, err := p.client.Disks.Remove(ctx, &diskpb.RemoveRequest{Disk: rec.bootDiskID}, virtax.WithIdempotentCall()); err != nil &&
			!virtax.IsNotFound(err) && !virtax.IsPreconditionFailed(err) {
			p.logger.Warn("failed to remove boot disk during DeletePod",
				slog.String("pod", key), slog.String("disk_id", rec.bootDiskID), slog.Any("error", err))
		}
	}
	for _, dID := range rec.extraDiskIDs {
		if dID == "" {
			continue
		}
		if _, err := p.client.Disks.Remove(ctx, &diskpb.RemoveRequest{Disk: dID}, virtax.WithIdempotentCall()); err != nil &&
			!virtax.IsNotFound(err) && !virtax.IsPreconditionFailed(err) {
			p.logger.Warn("failed to remove EmptyDir disk during DeletePod",
				slog.String("pod", key), slog.String("disk_id", dID), slog.Any("error", err))
		}
	}

	p.mu.Lock()
	if cur, still := p.pods[key]; still && cur == rec {
		delete(p.pods, key)
		delete(p.machineToPod, rec.machineID)
		p.updatePodGaugesLocked()
	}
	term := rec.pod.DeepCopy()
	p.mu.Unlock()

	if cb != nil {
		term.Status = terminatedPodStatus(term, "PodDeleted", 0)
		cb(term)
	}
	return nil
}

// GetPod returns a deep copy of the tracked pod.
func (p *Provider) GetPod(_ context.Context, namespace, name string) (*corev1.Pod, error) {
	key := podKey(namespace, name)
	p.mu.RLock()
	rec, ok := p.pods[key]
	var out *corev1.Pod
	if ok {
		out = rec.pod.DeepCopy()
	}
	p.mu.RUnlock()
	if !ok {
		return nil, errdefs.NotFoundf("pod %s not found", key)
	}
	return out, nil
}

// GetPodStatus returns a deep copy of the tracked pod's status.
func (p *Provider) GetPodStatus(ctx context.Context, namespace, name string) (*corev1.PodStatus, error) {
	pod, err := p.GetPod(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	return pod.Status.DeepCopy(), nil
}

// GetPods returns deep copies of all tracked pods.
func (p *Provider) GetPods(_ context.Context) ([]*corev1.Pod, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]*corev1.Pod, 0, len(p.pods))
	for _, rec := range p.pods {
		out = append(out, rec.pod.DeepCopy())
	}
	return out, nil
}

// cancelPipeReader cancels the backing log-stream context immediately when the
// HTTP caller closes the reader, preventing stalled goroutines.
type cancelPipeReader struct {
	*io.PipeReader
	cancel context.CancelFunc
}

func (r *cancelPipeReader) Close() error {
	r.cancel()
	return r.PipeReader.Close()
}

// GetContainerLogs streams stdout/stderr lines via Virtax Inside.Logs using an
// io.Pipe for both Follow=true and Follow=false (zero heap buffering), validates
// containerName against pod.Spec.Containers, routes sidecar-tagged lines, and
// refreshes the pod's idle hibernation timer.
func (p *Provider) GetContainerLogs(ctx context.Context, namespace, podName, containerName string, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	key := podKey(namespace, podName)
	target, err := p.lookupContainer(key, containerName)
	if err != nil {
		return nil, err
	}
	p.reaper.TouchActivity(key)

	streamOpts := virtax.StreamLogsOptions{
		Follow: opts.Follow,
	}
	if opts.Tail > 0 {
		if opts.Tail > math.MaxUint32 {
			streamOpts.Tail = math.MaxUint32
		} else {
			streamOpts.Tail = uint32(opts.Tail)
		}
	}

	streamCtx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	limit := opts.LimitBytes
	go func() {
		defer cancel()
		buf := getLogBuf()
		defer putLogBuf(buf)
		var written int
		sErr := p.client.StreamLogs(streamCtx, target.machineID, streamOpts, func(line *insidepb.Line) error {
			if !filterLogLineForContainer(line.GetLine(), target.resolvedName, target.isPrimary, target.sidecarNames) {
				return nil
			}
			formatLogLineTo(buf, line, opts.Timestamps)
			b := buf.Bytes()
			if limit > 0 {
				remaining := limit - written
				if remaining <= 0 {
					return io.EOF
				}
				if len(b) > remaining {
					b = b[:remaining]
				}
			}
			n, wErr := pw.Write(b)
			written += n
			if wErr != nil {
				return wErr
			}
			if limit > 0 && written >= limit {
				return io.EOF
			}
			return nil
		})
		if errors.Is(sErr, io.EOF) {
			sErr = nil
		}
		_ = pw.CloseWithError(sErr)
	}()
	return &cancelPipeReader{PipeReader: pr, cancel: cancel}, nil
}

// limitReadGuard enforces maxExecStdinBytes while streaming stdin live without
// buffering the entire payload into RAM.
type limitReadGuard struct {
	r         io.Reader
	remaining int64
}

func (l *limitReadGuard) Read(p []byte) (int, error) {
	if l.remaining <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, errdefs.InvalidInputf("exec stdin exceeds %d byte limit", maxExecStdinBytes)
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

// RunInContainer executes cmd inside the pod's microVM via streaming
// Inside.Exec (Client.ExecStream), validates containerName against
// pod.Spec.Containers, wakes the VM first if hibernated, and resets the idle
// hibernation timer.
func (p *Provider) RunInContainer(ctx context.Context, namespace, podName, containerName string, cmd []string, attach api.AttachIO) error {
	key := podKey(namespace, podName)
	target, err := p.lookupContainer(key, containerName)
	if err != nil {
		return err
	}
	p.reaper.TouchActivity(key)

	if target.hibernated {
		if _, wErr := p.client.WakeAndWait(ctx, target.machineID, p.pollInt); wErr != nil {
			return fmt.Errorf("wake hibernated pod %s for exec: %w", key, wErr)
		}
		p.markPodHibernated(key, false)
	}

	var (
		stdin  io.Reader
		stdout io.Writer
		stderr io.Writer
	)
	if attach != nil {
		if in := attach.Stdin(); in != nil {
			stdin = &limitReadGuard{r: in, remaining: maxExecStdinBytes}
		}
		if out := attach.Stdout(); out != nil {
			stdout = out
			defer func() { _ = out.Close() }()
		}
		if errW := attach.Stderr(); errW != nil {
			stderr = errW
			defer func() { _ = errW.Close() }()
		}
	}

	execOpts := virtax.ExecOptions{
		Env: map[string]string{"VX_CONTAINER": target.resolvedName},
	}
	if !target.isPrimary {
		execOpts.Env["VX_SIDECAR"] = target.resolvedName
	}

	res, err := p.client.ExecStream(ctx, target.machineID, cmd, execOpts, stdin, stdout, stderr)
	if err != nil && virtax.IsPreconditionFailed(err) {
		// Handle stale local hibernated flag when hibernation raced with Exec.
		if curMc, gErr := p.client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: target.machineID}); gErr == nil && curMc.GetPhase() == machinepb.Phase_PHASE_HIBERNATED {
			if _, wErr := p.client.WakeAndWait(ctx, target.machineID, p.pollInt); wErr != nil {
				return fmt.Errorf("wake hibernated pod %s for exec: %w", key, wErr)
			}
			p.markPodHibernated(key, false)
			if attach != nil && attach.Stdin() != nil {
				stdin = &limitReadGuard{r: attach.Stdin(), remaining: maxExecStdinBytes}
			}
			res, err = p.client.ExecStream(ctx, target.machineID, cmd, execOpts, stdin, stdout, stderr)
		}
	}
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("command exited with code %d", res.ExitCode)
	}
	return nil
}

// Resync rebuilds in-memory pod state from Virtax control-plane resources
// labeled with virtax.dev/managed-by=vx-kubelet so GetPodStatus and event
// handling recover seamlessly after a vx-kubelet restart.
func (p *Provider) Resync(ctx context.Context) (int, error) {
	machines, err := p.client.Machines.List(ctx, &machinecontrolpb.ListRequest{
		Matching: &machinepb.Matching{
			Labels: map[string]string{LabelManaged: "vx-kubelet"},
		},
	})
	if err != nil {
		return 0, fmt.Errorf("resync list managed machines: %w", err)
	}
	hostByMachine := make(map[string]string)
	hostnameByMachine := make(map[string]string)
	if hosts, hErr := p.client.Hosts.List(ctx, &hostpb.ListRequest{}); hErr == nil {
		for _, h := range hosts.GetHosts() {
			if mID := h.GetTo().GetMachine(); mID != "" {
				hostByMachine[mID] = h.GetId()
				hostnameByMachine[mID] = h.GetHostname()
			}
		}
	}

	restored := 0
	p.mu.Lock()
	for _, mc := range machines.GetMachines() {
		labels := mc.GetLabels()
		ns := labels[LabelPodNamespace]
		name := labels[LabelPodName]
		if ns == "" || name == "" {
			continue
		}
		key := podKey(ns, name)
		if _, exists := p.pods[key]; exists {
			continue
		}
		pod, sidecars := reconstructPodFromMachine(mc, ns, name, p.cfg.GuestServiceName)
		bootMode := "cold"
		if mc.GetFrom() != "" {
			bootMode = "point_clone"
		}
		pod.Labels[LabelBootMode] = bootMode
		podIP := extractMachineIP(mc)
		hib := mc.GetPhase() == machinepb.Phase_PHASE_HIBERNATED
		switch mc.GetPhase() {
		case machinepb.Phase_PHASE_RUNNING, machinepb.Phase_PHASE_HIBERNATED, machinepb.Phase_PHASE_PAUSED:
			pod.Status = runningPodStatus(pod, mc.GetId(), podIP, hib)
		case machinepb.Phase_PHASE_STOPPED:
			pod.Status = terminatedPodStatusFromPlaced(pod, mc, "MachineStopped")
		}
		bootDisk, extraDisks := extractBlockDiskIDs(mc)
		rec := &podRecord{
			key:          key,
			pod:          pod,
			machineID:    mc.GetId(),
			bootDiskID:   bootDisk,
			extraDiskIDs: extraDisks,
			hostID:       hostByMachine[mc.GetId()],
			exposeHost:   hostnameByMachine[mc.GetId()],
			pointID:      mc.GetFrom(),
			bootMode:     bootMode,
			workerNode:   mc.GetOn(),
			podIP:        podIP,
			hibernated:   hib,
			sidecars:     sidecars,
		}
		p.pods[key] = rec
		p.machineToPod[mc.GetId()] = key
		restored++
	}
	p.updatePodGaugesLocked()
	p.mu.Unlock()
	return restored, nil
}

// --- internal boot & clone helpers ---

type coldBootOptions struct {
	devices      []*machinepb.Device
	envValues    map[string]*machinepb.EnvValue
	guestSvcCfg  string
	allowStopped bool
}

func (p *Provider) bootColdOCIWithOptions(
	ctx context.Context,
	pod *corev1.Pod,
	in annotations.TemplateInput,
	labels map[string]string,
	opts coldBootOptions,
) (*clusterpb.Placed, string, error) {
	arch := machinepb.Architecture_ARCHITECTURE_X86_64
	dk, err := p.client.Disks.FromImage(ctx, &diskpb.FromImageRequest{
		Image:        in.Image,
		Architecture: &arch,
		Described: &machinepb.Described{
			Name:   strPtr(podResourceName(pod) + "-root"),
			Labels: &machinepb.Labels{Labels: labels},
		},
	})
	if err != nil {
		return nil, "", fmt.Errorf("create disk from image %q: %w", in.Image, err)
	}
	if !dk.GetReady() {
		if _, err := p.client.WaitForDiskReady(ctx, dk.GetId(), p.cfg.PollInterval); err != nil {
			_, _ = p.client.Disks.Remove(context.WithoutCancel(ctx), &diskpb.RemoveRequest{Disk: dk.GetId()}, virtax.WithIdempotentCall())
			return nil, "", fmt.Errorf("wait for disk %q from image %q: %w", dk.GetId(), in.Image, err)
		}
	}

	inside := &machinepb.Inside{
		Run: &machinepb.Run{
			Command:    in.Command,
			Args:       in.Args,
			WhenItEnds: restartPolicyToWhenItEnds(pod.Spec.RestartPolicy),
		},
	}
	if in.WorkingDir != "" {
		wd := in.WorkingDir
		inside.Run.Workdir = &wd
	}
	if in.User != "" {
		u := in.User
		inside.Run.User = &u
	}
	if len(opts.envValues) > 0 {
		inside.Environment = &machinepb.Environment{Env: opts.envValues}
	} else if len(in.Env) > 0 {
		envMap := make(map[string]*machinepb.EnvValue, len(in.Env))
		for k, v := range in.Env {
			envMap[k] = &machinepb.EnvValue{
				EnvValue: &machinepb.EnvValue_Value{Value: v},
			}
		}
		inside.Environment = &machinepb.Environment{Env: envMap}
	}
	if !p.cfg.DisableGuestService && p.cfg.GuestServiceName != "" && !opts.allowStopped {
		cfgStr := opts.guestSvcCfg
		inside.Services = []*machinepb.UsesService{
			{
				Service: p.cfg.GuestServiceName,
				Config:  &cfgStr,
			},
		}
	}

	placed, err := p.client.Machines.Create(ctx, &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Oci{
				Oci: &machinepb.FromOci{
					Disk:   dk.GetId(),
					Size:   &machinepb.Size{Cpus: in.CPUs, Memory: in.MemoryBytes},
					Inside: inside,
				},
			},
		},
		Devices: opts.devices,
		Described: &machinepb.Described{
			Name:   strPtr(podResourceName(pod)),
			Labels: &machinepb.Labels{Labels: labels},
		},
	})
	if err != nil {
		_, _ = p.client.Disks.Remove(context.WithoutCancel(ctx), &diskpb.RemoveRequest{Disk: dk.GetId()}, virtax.WithIdempotentCall())
		return nil, "", fmt.Errorf("create cold OCI machine for pod %s: %w", podKey(pod.Namespace, pod.Name), err)
	}

	// Real Virtax clusters auto-start machines on Machine.Create (setting
	// phase=PHASE_STOPPED, wanted=PHASE_RUNNING -> "stopped -> running"); only
	// call Machine.Start if wanted is not already PHASE_RUNNING (e.g. mockvirtax).
	if placed.GetPhase() == machinepb.Phase_PHASE_STOPPED && placed.GetWanted() != machinepb.Phase_PHASE_RUNNING {
		if _, err := p.client.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: placed.GetId()}); err != nil {
			p.cleanupMachineBestEffort(placed.GetId(), dk.GetId())
			return nil, "", fmt.Errorf("start cold OCI machine %q: %w", placed.GetId(), err)
		}
	}
	if opts.allowStopped {
		for {
			cur, gErr := p.client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: placed.GetId()})
			if gErr != nil {
				p.cleanupMachineBestEffort(placed.GetId(), dk.GetId())
				return nil, "", gErr
			}
			if cur.GetPhase() == machinepb.Phase_PHASE_RUNNING || cur.GetPhase() == machinepb.Phase_PHASE_STOPPED {
				return cur, dk.GetId(), nil
			}
			if sErr := sleepCtxLocal(ctx, p.pollInt); sErr != nil {
				p.cleanupMachineBestEffort(placed.GetId(), dk.GetId())
				return nil, "", sErr
			}
		}
	}
	running, err := p.client.WaitForPhase(ctx, placed.GetId(), machinepb.Phase_PHASE_RUNNING, p.pollInt)
	if err != nil {
		p.cleanupMachineBestEffort(placed.GetId(), dk.GetId())
		return nil, "", err
	}
	return running, dk.GetId(), nil
}

func sleepCtxLocal(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Provider) cloneFromExplicitPoint(
	ctx context.Context,
	pod *corev1.Pod,
	pointID string,
	labels map[string]string,
	devices []*machinepb.Device,
) (*clusterpb.Placed, string, int, error) {
	pt, err := p.client.Points.Get(ctx, &pointpb.GetRequest{Point: pointID})
	if err != nil {
		return nil, "", 0, fmt.Errorf("get point %q: %w", pointID, err)
	}
	srcDisk := firstPointDisk(pt, "")
	if srcDisk == "" {
		return nil, "", 0, errdefs.InvalidInputf("point %q has no disks to clone", pointID)
	}
	placed, err := p.client.CreateFromPoint(ctx, virtax.CreateFromPointRequest{
		PointID:              pointID,
		CopyFromDiskID:       srcDisk,
		CleanupDiskOnFailure: true,
		Name:                 podResourceName(pod),
		Labels:               labels,
		Devices:              devices,
	})
	if err != nil {
		return nil, "", 0, err
	}
	depth, _ := p.cache.PointDepth(pointID)
	if depth == 0 {
		depth = 1
	}
	return placed, extractBootDiskID(placed), depth, nil
}

func (p *Provider) cloneFromCachedEntry(
	ctx context.Context,
	pod *corev1.Pod,
	entry pointcache.Entry,
	maxLayerDepth int,
	tplKey string,
	tplIn annotations.TemplateInput,
	labels map[string]string,
	netDevices []*machinepb.Device,
	allDevices []*machinepb.Device,
) (*clusterpb.Placed, string, int, error) {
	if entry.Depth > maxLayerDepth {
		flat, err := p.flattenTemplate(ctx, pod, tplKey, tplIn, maxLayerDepth, labels, netDevices)
		if err != nil {
			return nil, "", 0, err
		}
		entry = flat
	}
	placed, bootDisk, depth, err := p.cloneFromExplicitPoint(ctx, pod, entry.PointID, labels, allDevices)
	if err != nil {
		return nil, "", 0, err
	}
	if entry.Depth > depth {
		depth = entry.Depth
	}
	return placed, bootDisk, depth, nil
}

func (p *Provider) cloneFromPod(
	ctx context.Context,
	pod *corev1.Pod,
	spec annotations.Spec,
	tplKey string,
	tplIn annotations.TemplateInput,
	labels map[string]string,
	netDevices []*machinepb.Device,
	allDevices []*machinepb.Device,
) (placed *clusterpb.Placed, bootDisk, sourcePt string, depth int, bootMode string, err error) {
	if !p.cfg.AllowCrossNamespaceFork && spec.ForkFromNamespace != pod.Namespace {
		return nil, "", "", 0, "", errdefs.InvalidInputf(
			"cross-namespace fork-from %q denied from namespace %q (multi-tenant isolation)",
			spec.ForkFromRef(), pod.Namespace,
		)
	}
	srcKey := spec.ForkFromRef()
	p.mu.RLock()
	src, ok := p.pods[srcKey]
	var srcMachineID, srcCapPt, srcTplKey string
	var srcDepth int
	var srcTplIn annotations.TemplateInput
	if ok {
		srcMachineID = src.machineID
		srcCapPt = src.capturedPointID
		srcDepth = src.depth
		srcTplKey = src.templateKey
		srcTplIn = src.templateInput
	}
	p.mu.RUnlock()
	if !ok {
		return nil, "", "", 0, "", errdefs.NotFoundf("fork-from source pod %s not found", srcKey)
	}

	if srcCapPt == "" && srcDepth+1 > spec.MaxLayerDepth {
		flat, fErr := p.flattenTemplate(ctx, pod, srcTplKey, srcTplIn, spec.MaxLayerDepth, labels, netDevices)
		if fErr != nil {
			return nil, "", "", 0, "", fErr
		}
		placed, bootDisk, depth, err = p.cloneFromExplicitPoint(ctx, pod, flat.PointID, labels, allDevices)
		return placed, bootDisk, flat.PointID, depth, "point_clone", err
	}

	ptID := srcCapPt
	if ptID == "" {
		pt, capErr := p.client.CaptureAndPinPoint(ctx, virtax.CaptureAndPinRequest{
			MachineID:    srcMachineID,
			Name:         podResourceName(pod) + "-fork-pt",
			Labels:       labels,
			PollInterval: p.pollInt,
		})
		if capErr != nil {
			if virtax.IsLayerDepthExceeded(capErr) {
				flat, fErr := p.flattenTemplate(ctx, pod, srcTplKey, srcTplIn, spec.MaxLayerDepth, labels, netDevices)
				if fErr != nil {
					return nil, "", "", 0, "", fErr
				}
				placed, bootDisk, depth, err = p.cloneFromExplicitPoint(ctx, pod, flat.PointID, labels, allDevices)
				return placed, bootDisk, flat.PointID, depth, "point_clone", err
			}
			return nil, "", "", 0, "", capErr
		}
		ptID = pt.GetId()
		newDepth := srcDepth + 1
		p.cache.RecordPointDepth(ptID, newDepth)
		p.mu.Lock()
		if cur, stillThere := p.pods[srcKey]; stillThere && cur.capturedPointID == "" {
			cur.capturedPointID = ptID
		}
		p.mu.Unlock()
	}

	placed, bootDisk, depth, err = p.cloneFromExplicitPoint(ctx, pod, ptID, labels, allDevices)
	if err != nil {
		return nil, "", "", 0, "", err
	}
	return placed, bootDisk, ptID, depth, "point_clone", nil
}

func (p *Provider) flattenTemplate(
	ctx context.Context,
	pod *corev1.Pod,
	tplKey string,
	tplIn annotations.TemplateInput,
	maxLayerDepth int,
	labels map[string]string,
	netDevices []*machinepb.Device,
) (pointcache.Entry, error) {
	if tplKey == "" {
		tplKey = annotations.ComputeTemplateKey(tplIn)
	}
	guestSvcCfg, _ := p.buildGuestServiceConfig(pod, nil)
	entry, err := p.cache.FlattenAndCapture(ctx, tplKey, maxLayerDepth, func(fCtx context.Context) (pointcache.Entry, error) {
		base, baseDisk, bErr := p.bootColdOCIWithOptions(fCtx, pod, tplIn, labels, coldBootOptions{
			devices:     netDevices,
			guestSvcCfg: guestSvcCfg,
		})
		if bErr != nil {
			return pointcache.Entry{}, bErr
		}
		pt, cErr := p.client.CaptureAndPinPoint(fCtx, virtax.CaptureAndPinRequest{
			MachineID:    base.GetId(),
			Name:         podResourceName(pod) + "-flat-pt",
			Labels:       labels,
			PollInterval: p.pollInt,
		})
		if cErr != nil {
			p.cleanupMachineBestEffort(base.GetId(), baseDisk)
			return pointcache.Entry{}, cErr
		}
		_, _ = p.client.Machines.Remove(context.WithoutCancel(fCtx), &machinecontrolpb.RemoveRequest{Machine: base.GetId()})
		p.metrics.PointCacheFlattens.Inc()
		return pointcache.Entry{
			Key:      tplKey,
			PointID:  pt.GetId(),
			DiskID:   firstPointDisk(pt, baseDisk),
			Depth:    1,
			PinnedOn: pt.GetPinned().GetOn(),
		}, nil
	})
	return entry, err
}

func (p *Provider) runInitContainers(ctx context.Context, pod *corev1.Pod, labels map[string]string) ([]corev1.ContainerStatus, error) {
	statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.InitContainers))
	for _, ic := range pod.Spec.InitContainers {
		in := extractTemplateInput(ic)
		initPod := pod.DeepCopy()
		initPod.Name = pod.Name + "-init-" + ic.Name
		initPod.Spec.RestartPolicy = corev1.RestartPolicyNever
		placed, dkID, err := p.bootColdOCIWithOptions(ctx, initPod, in, labels, coldBootOptions{
			allowStopped: true,
		})
		if err != nil {
			now := metav1.Now()
			statuses = append(statuses, corev1.ContainerStatus{
				Name:  ic.Name,
				Image: ic.Image,
				Ready: false,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   1,
						Reason:     "StartError",
						Message:    err.Error(),
						FinishedAt: now,
					},
				},
			})
			return statuses, fmt.Errorf("init container %q start failed: %w", ic.Name, err)
		}
		var stopped *clusterpb.Placed
		var waitErr error
		if placed.GetPhase() == machinepb.Phase_PHASE_STOPPED {
			stopped = placed
		} else {
			stopped, waitErr = p.client.WaitForPhase(ctx, placed.GetId(), machinepb.Phase_PHASE_STOPPED, p.pollInt)
		}
		p.cleanupMachineBestEffort(placed.GetId(), dkID)
		if waitErr != nil {
			now := metav1.Now()
			statuses = append(statuses, corev1.ContainerStatus{
				Name:        ic.Name,
				Image:       ic.Image,
				Ready:       false,
				ContainerID: "virtax://" + placed.GetId(),
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   1,
						Reason:     "Error",
						Message:    waitErr.Error(),
						FinishedAt: now,
					},
				},
			})
			return statuses, fmt.Errorf("init container %q failed: %w", ic.Name, waitErr)
		}
		code, reason := extractExitInfo(stopped, "Completed")
		now := metav1.Now()
		statuses = append(statuses, corev1.ContainerStatus{
			Name:        ic.Name,
			Image:       ic.Image,
			Ready:       code == 0,
			ContainerID: "virtax://" + placed.GetId(),
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   code,
					Reason:     reason,
					FinishedAt: now,
				},
			},
		})
		if code != 0 {
			return statuses, fmt.Errorf("init container %q exited with code %d (%s)", ic.Name, code, reason)
		}
	}
	return statuses, nil
}

func (p *Provider) cleanupMachineBestEffort(machineID, diskID string) {
	p.cleanupCreatedResourcesBestEffort("", machineID, diskID, nil)
}

func (p *Provider) cleanupDisksBestEffort(diskIDs []string) {
	if len(diskIDs) == 0 {
		return
	}
	p.cleanupCreatedResourcesBestEffort("", "", "", diskIDs)
}

func (p *Provider) cleanupCreatedResourcesBestEffort(hostID, machineID, diskID string, extraDiskIDs []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if hostID != "" {
		_, _ = p.client.Hosts.Remove(ctx, &hostpb.RemoveRequest{Host: hostID}, virtax.WithIdempotentCall())
	}
	if machineID != "" {
		if _, err := p.client.Machines.Remove(ctx, &machinecontrolpb.RemoveRequest{Machine: machineID}, virtax.WithIdempotentCall()); err != nil && virtax.IsPreconditionFailed(err) {
			_, _ = p.client.Machines.Stop(ctx, &machinecontrolpb.StopRequest{Machine: machineID})
			_, _ = p.client.WaitForPhase(ctx, machineID, machinepb.Phase_PHASE_STOPPED, p.pollInt)
			_, _ = p.client.Machines.Remove(ctx, &machinecontrolpb.RemoveRequest{Machine: machineID}, virtax.WithIdempotentCall())
		}
		p.cache.RemoveMachine(machineID)
	}
	if diskID != "" {
		_, _ = p.client.Disks.Remove(ctx, &diskpb.RemoveRequest{Disk: diskID}, virtax.WithIdempotentCall())
	}
	for _, dID := range extraDiskIDs {
		if dID != "" {
			_, _ = p.client.Disks.Remove(ctx, &diskpb.RemoveRequest{Disk: dID}, virtax.WithIdempotentCall())
		}
	}
}
