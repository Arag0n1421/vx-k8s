package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/internal/probes"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
)

type sidecarRecord struct {
	name    string
	image   string
	command []string
	args    []string
	env     map[string]string
	workdir string
	started bool
}

func sidecarLogPrefix(name string) string {
	return "[sidecar:" + name + "] "
}

func (p *Provider) buildGuestServiceConfig(pod *corev1.Pod, sidecars []guestservice.SidecarSpec) (string, error) {
	if p.cfg.DisableGuestService || p.cfg.GuestServiceName == "" {
		return "", nil
	}
	hostname := pod.Spec.Hostname
	if hostname == "" {
		hostname = pod.Name
	}
	meta := guestservice.PodMetadata{
		PodNamespace: pod.Namespace,
		PodName:      pod.Name,
		PodUID:       string(pod.UID),
		Hostname:     hostname,
		NodeName:     p.cfg.NodeName,
		Labels:       pod.Labels,
		Annotations:  pod.Annotations,
		Sidecars:     sidecars,
	}
	b, err := json.Marshal(meta)
	if err != nil {
		return "", fmt.Errorf("marshal vx-k8s-guest config for %s: %w", podKey(pod.Namespace, pod.Name), err)
	}
	return string(b), nil
}

// extractSidecarSpecs resolves environment variables and builds deterministic
// startup records for pod.Spec.Containers[1:]. Both K8s Secret-sourced values
// and write-only Virtax secret refs are redacted inside guest JSON config
// (pod.json / Inside.Services.Config) so secret values are never persisted in
// plaintext metadata. Write-only Virtax secret placeholders are omitted from
// Exec env so processes never receive fake literal strings.
func (p *Provider) extractSidecarSpecs(pod *corev1.Pod) ([]sidecarRecord, []guestservice.SidecarSpec, error) {
	if len(pod.Spec.Containers) <= 1 {
		return nil, nil, nil
	}
	records := make([]sidecarRecord, 0, len(pod.Spec.Containers)-1)
	specs := make([]guestservice.SidecarSpec, 0, len(pod.Spec.Containers)-1)
	for _, c := range pod.Spec.Containers[1:] {
		resolvedEnv, secretKeys, err := p.resolveContainerEnvWithSources(pod, c)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve env for sidecar %q: %w", c.Name, err)
		}
		var (
			execEnvMap map[string]string
			specEnvMap map[string]string
		)
		if len(resolvedEnv) > 0 {
			execEnvMap = make(map[string]string, len(resolvedEnv))
			specEnvMap = make(map[string]string, len(resolvedEnv))
			for k, v := range resolvedEnv {
				switch ev := v.GetEnvValue().(type) {
				case *machinepb.EnvValue_Value:
					execEnvMap[k] = ev.Value
					if secretKeys[k] {
						specEnvMap[k] = "<redacted:secret>"
					} else {
						specEnvMap[k] = ev.Value
					}
				case *machinepb.EnvValue_Secret:
					if ev.Secret != nil {
						specEnvMap[k] = "<" + p.cfg.SecretStorePrefix + ev.Secret.GetStore() + "/" + ev.Secret.GetName() + ">"
					}
				}
			}
		}
		cmd := append([]string(nil), c.Command...)
		args := append([]string(nil), c.Args...)
		records = append(records, sidecarRecord{
			name:    c.Name,
			image:   c.Image,
			command: cmd,
			args:    args,
			env:     execEnvMap,
			workdir: c.WorkingDir,
		})
		specs = append(specs, guestservice.SidecarSpec{
			Name:       c.Name,
			Image:      c.Image,
			Command:    cmd,
			Args:       args,
			Env:        specEnvMap,
			WorkingDir: c.WorkingDir,
		})
	}
	return records, specs, nil
}

// launchSidecars starts secondary containers inside the running guest microVM
// via Inside.Exec using positional-arg wrappers (zero shell injection) that
// prefix output with [sidecar:<name>] for per-container log routing.
func (p *Provider) launchSidecars(ctx context.Context, machineID string, sidecars []sidecarRecord) error {
	for i := range sidecars {
		sc := &sidecars[i]
		var cmd []string
		if len(sc.command) > 0 {
			// Positional args avoid shell interpolation of container names or arguments.
			const wrapper = `name="$1"; shift; ("$@" 2>&1 | sed "s/^/[sidecar:${name}] /") >/proc/1/fd/1 2>&1 &`
			cmd = make([]string, 0, 5+len(sc.command)+len(sc.args))
			cmd = append(cmd, "/bin/sh", "-c", wrapper, "_", sc.name)
			cmd = append(cmd, sc.command...)
			cmd = append(cmd, sc.args...)
		} else {
			cmd = []string{"vx-sidecar-start", sc.name, sc.image}
		}
		execEnv := make(map[string]string, len(sc.env)+1)
		for k, v := range sc.env {
			execEnv[k] = v
		}
		execEnv["VX_SIDECAR_NAME"] = sc.name
		execEnv["VX_CONTAINER"] = sc.name
		if _, err := p.client.ExecInMachine(ctx, machineID, cmd, virtax.ExecOptions{
			Cwd: sc.workdir,
			Env: execEnv,
		}); err != nil {
			return fmt.Errorf("launch sidecar %q on machine %q: %w", sc.name, machineID, err)
		}
		sc.started = true
	}
	return nil
}

// runStartupAndReadinessProbes executes StartupProbe (if declared) followed by
// ReadinessProbe (if declared) for a container.
func (p *Provider) runStartupAndReadinessProbes(ctx context.Context, machineID, podIP string, c corev1.Container, includeStartup bool) error {
	if includeStartup && c.StartupProbe != nil {
		if err := p.probeRunner.WaitForSuccess(ctx, probes.Target{
			MachineID: machineID,
			PodIP:     podIP,
			Container: c,
			ProbeName: "startup",
		}, c.StartupProbe); err != nil {
			return err
		}
	}
	if c.ReadinessProbe != nil {
		if err := p.probeRunner.WaitForSuccess(ctx, probes.Target{
			MachineID: machineID,
			PodIP:     podIP,
			Container: c,
			ProbeName: "readiness",
		}, c.ReadinessProbe); err != nil {
			return err
		}
	}
	return nil
}

// startLivenessProbes launches background liveness loops for any container in
// the pod declaring a LivenessProbe. Safe to call repeatedly (idempotent while
// already running; resumes cleanly after wake-from-hibernation).
func (p *Provider) startLivenessProbes(key string) {
	p.mu.Lock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting || rec.hibernated || rec.probeCancel != nil {
		p.mu.Unlock()
		return
	}
	var targets []probes.Target
	var specs []*corev1.Probe
	for _, c := range rec.pod.Spec.Containers {
		if c.LivenessProbe == nil {
			continue
		}
		targets = append(targets, probes.Target{
			MachineID: rec.machineID,
			PodIP:     rec.podIP,
			Container: c,
			ProbeName: "liveness",
		})
		specs = append(specs, c.LivenessProbe.DeepCopy())
	}
	if len(targets) == 0 {
		p.mu.Unlock()
		return
	}
	probeCtx, cancel := context.WithCancel(context.Background())
	rec.probeCancel = cancel
	p.mu.Unlock()

	for i := range targets {
		tgt := targets[i]
		probeSpec := specs[i]
		p.probeWG.Add(1)
		go func() {
			defer p.probeWG.Done()
			p.probeRunner.WatchLiveness(probeCtx, tgt, probeSpec, probes.WatchCallbacks{
				OnFailureThreshold: func(ctx context.Context, last probes.Result) {
					p.handleLivenessFailure(ctx, key, tgt.MachineID, tgt.Container, last)
				},
			})
		}()
	}
}

func (p *Provider) stopLivenessProbes(key string) {
	p.mu.Lock()
	rec, ok := p.pods[key]
	var cancel context.CancelFunc
	if ok && rec.probeCancel != nil {
		cancel = rec.probeCancel
		rec.probeCancel = nil
	}
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (p *Provider) stopAllLivenessProbes() {
	p.mu.Lock()
	var cancels []context.CancelFunc
	for _, rec := range p.pods {
		if rec.probeCancel != nil {
			cancels = append(cancels, rec.probeCancel)
			rec.probeCancel = nil
		}
	}
	p.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (p *Provider) handleLivenessFailure(ctx context.Context, key, machineID string, c corev1.Container, last probes.Result) {
	p.mu.Lock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting || rec.hibernated || rec.machineID != machineID || ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	if rec.containerReady == nil {
		rec.containerReady = make(map[string]bool, len(rec.pod.Spec.Containers))
	}
	if rec.restartCounts == nil {
		rec.restartCounts = make(map[string]int32, len(rec.pod.Spec.Containers))
	}
	rec.containerReady[c.Name] = false
	rec.restartCounts[c.Name]++
	rec.restarting = true
	rec.pod.Status = buildPodStatusLocked(rec)
	for i := range rec.pod.Status.Conditions {
		if rec.pod.Status.Conditions[i].Type == corev1.PodReady || rec.pod.Status.Conditions[i].Type == corev1.ContainersReady {
			rec.pod.Status.Conditions[i].Reason = "LivenessProbeFailed"
			rec.pod.Status.Conditions[i].Message = last.Message
		}
	}
	snapshot := rec.pod.DeepCopy()
	cb := p.notifyPod
	p.mu.Unlock()

	defer func() {
		p.mu.Lock()
		if cur, still := p.pods[key]; still && cur.machineID == machineID {
			cur.restarting = false
		}
		p.mu.Unlock()
	}()

	if cb != nil {
		cb(snapshot)
	}
	p.logger.Warn("liveness probe failed threshold; restarting microVM",
		slog.String("pod", key),
		slog.String("container", c.Name),
		slog.String("machine_id", machineID),
		slog.String("detail", last.Message),
	)

	// Virtax v0.1.19 Machine service exposes Stop and Start (no dedicated Restart RPC).
	if !p.isPodActiveForMachine(key, machineID, ctx) {
		return
	}
	if _, err := p.client.Machines.Stop(ctx, &machinecontrolpb.StopRequest{Machine: machineID}); err != nil {
		if ctx.Err() != nil || virtax.IsNotFound(err) {
			return
		}
		if virtax.IsPreconditionFailed(err) {
			curMc, gErr := p.client.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
			if gErr != nil || curMc.GetPhase() == machinepb.Phase_PHASE_HIBERNATED {
				return
			}
			if curMc.GetPhase() != machinepb.Phase_PHASE_STOPPED {
				p.logger.Warn("cannot restart machine after liveness failure",
					slog.String("pod", key), slog.String("phase", curMc.GetPhase().String()), slog.Any("error", err))
				return
			}
		} else {
			p.logger.Warn("failed to stop machine after liveness failure",
				slog.String("pod", key), slog.String("machine_id", machineID), slog.Any("error", err))
			return
		}
	} else {
		if _, err := p.client.WaitForPhase(ctx, machineID, machinepb.Phase_PHASE_STOPPED, p.pollInt); err != nil {
			if ctx.Err() == nil {
				p.logger.Warn("failed waiting for machine stop during liveness restart",
					slog.String("pod", key), slog.String("machine_id", machineID), slog.Any("error", err))
			}
			return
		}
	}

	if !p.isPodActiveForMachine(key, machineID, ctx) {
		return
	}
	if _, err := p.client.Machines.Start(ctx, &machinecontrolpb.StartRequest{Machine: machineID}); err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed to start machine during liveness restart",
				slog.String("pod", key), slog.String("machine_id", machineID), slog.Any("error", err))
		}
		return
	}
	running, err := p.client.WaitForPhase(ctx, machineID, machinepb.Phase_PHASE_RUNNING, p.pollInt)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed waiting for machine start during liveness restart",
				slog.String("pod", key), slog.String("machine_id", machineID), slog.Any("error", err))
		}
		return
	}

	ready := true
	if c.ReadinessProbe != nil {
		if rErr := p.runStartupAndReadinessProbes(ctx, machineID, extractMachineIP(running), c, false); rErr != nil {
			if ctx.Err() != nil {
				return
			}
			ready = false
		}
	}

	p.mu.Lock()
	rec, ok = p.pods[key]
	if !ok || rec.deleting || rec.hibernated || rec.machineID != machineID || ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	if rec.containerReady == nil {
		rec.containerReady = make(map[string]bool, len(rec.pod.Spec.Containers))
	}
	rec.containerReady[c.Name] = ready
	if ip := extractMachineIP(running); ip != "" {
		rec.podIP = ip
	}
	rec.pod.Status = buildPodStatusLocked(rec)
	p.updatePodGaugesLocked()
	snapshot = rec.pod.DeepCopy()
	cb = p.notifyPod
	p.mu.Unlock()

	if cb != nil {
		cb(snapshot)
	}
}

func (p *Provider) isPodActiveForMachine(key, machineID string, ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	p.mu.RLock()
	rec, ok := p.pods[key]
	active := ok && !rec.deleting && !rec.hibernated && rec.machineID == machineID
	p.mu.RUnlock()
	return active
}

type containerLookup struct {
	machineID    string
	hibernated   bool
	resolvedName string
	isPrimary    bool
	sidecarNames []string
}

func (p *Provider) lookupContainer(key, containerName string) (containerLookup, error) {
	p.mu.RLock()
	rec, ok := p.pods[key]
	if !ok || rec.deleting {
		p.mu.RUnlock()
		return containerLookup{}, errdefs.NotFoundf("pod %s not found", key)
	}
	containers := rec.pod.Spec.Containers
	if len(containers) == 0 {
		p.mu.RUnlock()
		return containerLookup{}, errdefs.NotFoundf("pod %s has no containers", key)
	}
	target := containerName
	if target == "" {
		target = containers[0].Name
	}
	foundIdx := -1
	var sidecarNames []string
	for i, c := range containers {
		if i > 0 {
			sidecarNames = append(sidecarNames, c.Name)
		}
		if c.Name == target {
			foundIdx = i
		}
	}
	mID := rec.machineID
	hib := rec.hibernated
	p.mu.RUnlock()
	if foundIdx < 0 {
		return containerLookup{}, errdefs.NotFoundf("container %q not found in pod %s", target, key)
	}
	return containerLookup{
		machineID:    mID,
		hibernated:   hib,
		resolvedName: target,
		isPrimary:    foundIdx == 0,
		sidecarNames: sidecarNames,
	}, nil
}

func filterLogLineForContainer(raw, targetName string, isPrimary bool, sidecarNames []string) bool {
	if !isPrimary {
		return strings.HasPrefix(raw, sidecarLogPrefix(targetName))
	}
	for _, sc := range sidecarNames {
		if strings.HasPrefix(raw, sidecarLogPrefix(sc)) {
			return false
		}
	}
	return true
}
