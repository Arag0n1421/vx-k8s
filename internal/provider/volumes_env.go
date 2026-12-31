package provider

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
)

const (
	defaultEmptyDirSizeBytes = uint64(1) << 30 // 1 GiB
	minEmptyDirSizeBytes     = uint64(1) << 20 // 1 MiB
	defaultSecretFileMode    = uint32(0o644)
)

type projectedFile struct {
	path string
	data []byte
	mode uint32
}

// resolveContainerEnv resolves K8s EnvFrom (ConfigMapRef, SecretRef) and direct
// Env (Value, ValueFrom.FieldRef, ConfigMapKeyRef, SecretKeyRef) following K8s
// precedence (direct Env overrides EnvFrom). Values prefixed with
// Config.SecretStorePrefix (default "virtax-secret:<store>/<key>") map directly
// onto Virtax's write-only machinepb.EnvValue_Secret.
func (p *Provider) resolveContainerEnv(pod *corev1.Pod, c corev1.Container) (map[string]*machinepb.EnvValue, error) {
	env, _, err := p.resolveContainerEnvWithSources(pod, c)
	return env, err
}

func (p *Provider) resolveContainerEnvWithSources(pod *corev1.Pod, c corev1.Container) (map[string]*machinepb.EnvValue, map[string]bool, error) {
	if len(c.EnvFrom) == 0 && len(c.Env) == 0 {
		return nil, nil, nil
	}
	out := make(map[string]*machinepb.EnvValue, len(c.Env))
	secretKeys := make(map[string]bool)

	// 1. EnvFrom sources in declaration order.
	for _, ef := range c.EnvFrom {
		prefix := ef.Prefix
		switch {
		case ef.ConfigMapRef != nil:
			optional := ef.ConfigMapRef.Optional != nil && *ef.ConfigMapRef.Optional
			cm, err := p.getConfigMap(pod.Namespace, ef.ConfigMapRef.Name, optional)
			if err != nil {
				return nil, nil, fmt.Errorf("envFrom configMap %s/%s: %w", pod.Namespace, ef.ConfigMapRef.Name, err)
			}
			if cm == nil {
				continue
			}
			for k, v := range cm.Data {
				ev, err := p.toEnvValueStrict(v)
				if err != nil {
					return nil, nil, fmt.Errorf("envFrom configMap %s/%s key %q: %w", pod.Namespace, ef.ConfigMapRef.Name, k, err)
				}
				name := prefix + k
				out[name] = ev
				delete(secretKeys, name)
			}
		case ef.SecretRef != nil:
			optional := ef.SecretRef.Optional != nil && *ef.SecretRef.Optional
			sec, err := p.getSecret(pod.Namespace, ef.SecretRef.Name, optional)
			if err != nil {
				return nil, nil, fmt.Errorf("envFrom secret %s/%s: %w", pod.Namespace, ef.SecretRef.Name, err)
			}
			if sec == nil {
				continue
			}
			for k, v := range sec.Data {
				ev, err := p.toEnvValueStrict(string(v))
				if err != nil {
					return nil, nil, fmt.Errorf("envFrom secret %s/%s key %q: %w", pod.Namespace, ef.SecretRef.Name, k, err)
				}
				name := prefix + k
				out[name] = ev
				secretKeys[name] = true
			}
		}
	}

	// 2. Direct Env entries (override EnvFrom).
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			val, err := p.toEnvValueStrict(e.Value)
			if err != nil {
				return nil, nil, fmt.Errorf("env %q: %w", e.Name, err)
			}
			out[e.Name] = val
			delete(secretKeys, e.Name)
			continue
		}
		vf := e.ValueFrom
		switch {
		case vf.FieldRef != nil:
			v, ok, err := p.resolveFieldRef(pod, vf.FieldRef.FieldPath)
			if err != nil {
				return nil, nil, fmt.Errorf("env %q fieldRef %q: %w", e.Name, vf.FieldRef.FieldPath, err)
			}
			if ok {
				out[e.Name] = &machinepb.EnvValue{
					EnvValue: &machinepb.EnvValue_Value{Value: v},
				}
				delete(secretKeys, e.Name)
			}
		case vf.ConfigMapKeyRef != nil:
			optional := vf.ConfigMapKeyRef.Optional != nil && *vf.ConfigMapKeyRef.Optional
			cm, err := p.getConfigMap(pod.Namespace, vf.ConfigMapKeyRef.Name, optional)
			if err != nil {
				return nil, nil, fmt.Errorf("env %q configMapKeyRef %s/%s: %w", e.Name, pod.Namespace, vf.ConfigMapKeyRef.Name, err)
			}
			if cm == nil {
				continue
			}
			v, exists := cm.Data[vf.ConfigMapKeyRef.Key]
			if !exists {
				if optional {
					continue
				}
				return nil, nil, errdefs.NotFoundf("key %q not found in configMap %s/%s", vf.ConfigMapKeyRef.Key, pod.Namespace, vf.ConfigMapKeyRef.Name)
			}
			ev, err := p.toEnvValueStrict(v)
			if err != nil {
				return nil, nil, fmt.Errorf("env %q: %w", e.Name, err)
			}
			out[e.Name] = ev
			delete(secretKeys, e.Name)
		case vf.SecretKeyRef != nil:
			optional := vf.SecretKeyRef.Optional != nil && *vf.SecretKeyRef.Optional
			sec, err := p.getSecret(pod.Namespace, vf.SecretKeyRef.Name, optional)
			if err != nil {
				return nil, nil, fmt.Errorf("env %q secretKeyRef %s/%s: %w", e.Name, pod.Namespace, vf.SecretKeyRef.Name, err)
			}
			if sec == nil {
				continue
			}
			raw, exists := sec.Data[vf.SecretKeyRef.Key]
			if !exists {
				if optional {
					continue
				}
				return nil, nil, errdefs.NotFoundf("key %q not found in secret %s/%s", vf.SecretKeyRef.Key, pod.Namespace, vf.SecretKeyRef.Name)
			}
			ev, err := p.toEnvValueStrict(string(raw))
			if err != nil {
				return nil, nil, fmt.Errorf("env %q: %w", e.Name, err)
			}
			out[e.Name] = ev
			secretKeys[e.Name] = true
		}
	}

	return out, secretKeys, nil
}

func (p *Provider) toEnvValueStrict(raw string) (*machinepb.EnvValue, error) {
	prefix := p.cfg.SecretStorePrefix
	if prefix != "" && strings.HasPrefix(raw, prefix) {
		ref, err := parseSecretStoreRef(strings.TrimPrefix(raw, prefix))
		if err != nil {
			return nil, err
		}
		return &machinepb.EnvValue{
			EnvValue: &machinepb.EnvValue_Secret{Secret: ref},
		}, nil
	}
	return &machinepb.EnvValue{
		EnvValue: &machinepb.EnvValue_Value{Value: raw},
	}, nil
}

func parseSecretStoreRef(spec string) (*machinepb.SecretRef, error) {
	if strings.Contains(spec, "..") || strings.ContainsAny(spec, " \t\r\n\x00") {
		return nil, errdefs.InvalidInputf("invalid Virtax secret ref %q", spec)
	}
	slash := strings.IndexByte(spec, '/')
	if slash <= 0 || slash == len(spec)-1 || strings.IndexByte(spec[slash+1:], '/') >= 0 {
		return nil, errdefs.InvalidInputf("Virtax secret ref %q must have format <store>/<key>", spec)
	}
	store := spec[:slash]
	key := spec[slash+1:]
	return &machinepb.SecretRef{Store: store, Name: key}, nil
}

func (p *Provider) resolveFieldRef(pod *corev1.Pod, fieldPath string) (string, bool, error) {
	switch fieldPath {
	case "metadata.name":
		return pod.Name, true, nil
	case "metadata.namespace":
		return pod.Namespace, true, nil
	case "metadata.uid":
		return string(pod.UID), true, nil
	case "spec.nodeName":
		if pod.Spec.NodeName != "" {
			return pod.Spec.NodeName, true, nil
		}
		return p.cfg.NodeName, true, nil
	case "status.podIP":
		return pod.Status.PodIP, pod.Status.PodIP != "", nil
	}
	if strings.HasPrefix(fieldPath, "metadata.labels['") && strings.HasSuffix(fieldPath, "']") {
		k := strings.TrimSuffix(strings.TrimPrefix(fieldPath, "metadata.labels['"), "']")
		return pod.Labels[k], true, nil
	}
	if strings.HasPrefix(fieldPath, "metadata.annotations['") && strings.HasSuffix(fieldPath, "']") {
		k := strings.TrimSuffix(strings.TrimPrefix(fieldPath, "metadata.annotations['"), "']")
		return pod.Annotations[k], true, nil
	}
	return "", false, errdefs.InvalidInputf("unsupported downward API fieldPath %q", fieldPath)
}

func (p *Provider) getConfigMap(namespace, name string, optional bool) (*corev1.ConfigMap, error) {
	if p.cfg.ConfigMapLister == nil {
		if optional {
			return nil, nil
		}
		return nil, fmt.Errorf("ConfigMapLister not configured for %s/%s", namespace, name)
	}
	cm, err := p.cfg.ConfigMapLister.ConfigMaps(namespace).Get(name)
	if err != nil {
		if optional && isK8sNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return cm, nil
}

func (p *Provider) getSecret(namespace, name string, optional bool) (*corev1.Secret, error) {
	if p.cfg.SecretLister == nil {
		if optional {
			return nil, nil
		}
		return nil, fmt.Errorf("SecretLister not configured for %s/%s", namespace, name)
	}
	sec, err := p.cfg.SecretLister.Secrets(namespace).Get(name)
	if err != nil {
		if optional && isK8sNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return sec, nil
}

func isK8sNotFound(err error) bool {
	if err == nil {
		return false
	}
	return errdefs.IsNotFound(err) || strings.Contains(strings.ToLower(err.Error()), "not found")
}

// collectProjectedFiles gathers ConfigMap and Secret volume files referenced by
// container VolumeMounts and sanitizes every target path against traversal.
func (p *Provider) collectProjectedFiles(pod *corev1.Pod) ([]projectedFile, error) {
	if len(pod.Spec.Volumes) == 0 || len(pod.Spec.Containers) == 0 {
		return nil, nil
	}
	volByName := make(map[string]corev1.Volume, len(pod.Spec.Volumes))
	for _, v := range pod.Spec.Volumes {
		volByName[v.Name] = v
	}

	var (
		files []projectedFile
		seen  = make(map[string]struct{})
	)
	for _, c := range pod.Spec.Containers {
		for _, m := range c.VolumeMounts {
			vol, ok := volByName[m.Name]
			if !ok {
				continue
			}
			switch {
			case vol.ConfigMap != nil:
				optional := vol.ConfigMap.Optional != nil && *vol.ConfigMap.Optional
				cm, err := p.getConfigMap(pod.Namespace, vol.ConfigMap.Name, optional)
				if err != nil {
					return nil, fmt.Errorf("mount configMap volume %q (%s/%s): %w", m.Name, pod.Namespace, vol.ConfigMap.Name, err)
				}
				if cm == nil {
					continue
				}
				defaultMode := defaultSecretFileMode
				if vol.ConfigMap.DefaultMode != nil {
					defaultMode = uint32(*vol.ConfigMap.DefaultMode)
				}
				entries, err := projectConfigMapEntries(cm, vol.ConfigMap.Items, defaultMode, m)
				if err != nil {
					return nil, fmt.Errorf("project configMap volume %q: %w", m.Name, err)
				}
				for _, e := range entries {
					if _, dup := seen[e.path]; dup {
						continue
					}
					seen[e.path] = struct{}{}
					files = append(files, e)
				}

			case vol.Secret != nil:
				optional := vol.Secret.Optional != nil && *vol.Secret.Optional
				sec, err := p.getSecret(pod.Namespace, vol.Secret.SecretName, optional)
				if err != nil {
					return nil, fmt.Errorf("mount secret volume %q (%s/%s): %w", m.Name, pod.Namespace, vol.Secret.SecretName, err)
				}
				if sec == nil {
					continue
				}
				defaultMode := defaultSecretFileMode
				if vol.Secret.DefaultMode != nil {
					defaultMode = uint32(*vol.Secret.DefaultMode)
				}
				entries, err := projectSecretEntries(sec, vol.Secret.Items, defaultMode, m)
				if err != nil {
					return nil, fmt.Errorf("project secret volume %q: %w", m.Name, err)
				}
				for _, e := range entries {
					if _, dup := seen[e.path]; dup {
						continue
					}
					seen[e.path] = struct{}{}
					files = append(files, e)
				}
			}
		}
	}
	return files, nil
}

func projectConfigMapEntries(cm *corev1.ConfigMap, items []corev1.KeyToPath, defaultMode uint32, mount corev1.VolumeMount) ([]projectedFile, error) {
	data := make(map[string][]byte, len(cm.Data)+len(cm.BinaryData))
	for k, v := range cm.Data {
		data[k] = []byte(v)
	}
	for k, v := range cm.BinaryData {
		data[k] = v
	}
	return projectKeyData(data, items, defaultMode, mount)
}

func projectSecretEntries(sec *corev1.Secret, items []corev1.KeyToPath, defaultMode uint32, mount corev1.VolumeMount) ([]projectedFile, error) {
	return projectKeyData(sec.Data, items, defaultMode, mount)
}

func projectKeyData(data map[string][]byte, items []corev1.KeyToPath, defaultMode uint32, mount corev1.VolumeMount) ([]projectedFile, error) {
	base, err := sanitizeGuestMountPath(mount.MountPath)
	if err != nil {
		return nil, err
	}
	var out []projectedFile
	if len(items) == 0 {
		if mount.SubPath != "" {
			if err := rejectTraversal(mount.SubPath); err != nil {
				return nil, err
			}
			content, exists := data[mount.SubPath]
			if !exists {
				return nil, errdefs.NotFoundf("subPath key %q not found in volume %q", mount.SubPath, mount.Name)
			}
			out = append(out, projectedFile{path: base, data: content, mode: defaultMode})
			return out, nil
		}
		for k, v := range data {
			target, err := joinSanitizedGuestPath(base, k)
			if err != nil {
				return nil, err
			}
			out = append(out, projectedFile{path: target, data: v, mode: defaultMode})
		}
		return out, nil
	}

	for _, it := range items {
		content, exists := data[it.Key]
		if !exists {
			return nil, errdefs.NotFoundf("item key %q not found in volume %q", it.Key, mount.Name)
		}
		if mount.SubPath != "" && it.Path != mount.SubPath {
			continue
		}
		mode := defaultMode
		if it.Mode != nil {
			mode = uint32(*it.Mode)
		}
		var target string
		if mount.SubPath != "" {
			target = base
		} else {
			target, err = joinSanitizedGuestPath(base, it.Path)
			if err != nil {
				return nil, err
			}
		}
		out = append(out, projectedFile{path: target, data: content, mode: mode})
	}
	return out, nil
}

func sanitizeGuestMountPath(p string) (string, error) {
	if p == "" || !strings.HasPrefix(p, "/") {
		return "", errdefs.InvalidInputf("volume mountPath %q must be absolute", p)
	}
	if err := rejectTraversal(p); err != nil {
		return "", err
	}
	return path.Clean(p), nil
}

func joinSanitizedGuestPath(base, rel string) (string, error) {
	if rel == "" || strings.HasPrefix(rel, "/") {
		return "", errdefs.InvalidInputf("volume relative path %q must be non-empty and relative", rel)
	}
	if err := rejectTraversal(rel); err != nil {
		return "", err
	}
	joined := path.Clean(path.Join(base, rel))
	if !strings.HasPrefix(joined, base+"/") && joined != base {
		return "", errdefs.InvalidInputf("volume path %q escapes mountPath %q", rel, base)
	}
	return joined, nil
}

func rejectTraversal(p string) error {
	if strings.ContainsRune(p, 0) {
		return errors.New("path must not contain NUL bytes")
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return errdefs.InvalidInputf("path %q must not contain '..' traversal", p)
		}
	}
	return nil
}

func (p *Provider) writeProjectedFiles(ctx context.Context, machineID string, files []projectedFile) error {
	for _, f := range files {
		if _, err := p.client.WriteFile(ctx, machineID, f.path, f.data, f.mode, ""); err != nil {
			return fmt.Errorf("project file %q into machine %q via Fs.Write: %w", f.path, machineID, err)
		}
	}
	return nil
}

// provisionEmptyDirDisks provisions Virtax block disks for non-memory EmptyDir
// volumes (StorageMediumMemory stays in guest tmpfs).
func (p *Provider) provisionEmptyDirDisks(ctx context.Context, pod *corev1.Pod, labels map[string]string) ([]*machinepb.Device, []string, error) {
	if len(pod.Spec.Volumes) == 0 {
		return nil, nil, nil
	}
	mountByVol := make(map[string]string)
	for _, c := range pod.Spec.Containers {
		for _, m := range c.VolumeMounts {
			if _, exists := mountByVol[m.Name]; !exists {
				mountByVol[m.Name] = m.MountPath
			}
		}
	}

	var (
		devices []*machinepb.Device
		diskIDs []string
	)
	for _, v := range pod.Spec.Volumes {
		ed := v.EmptyDir
		if ed == nil {
			continue
		}
		if ed.Medium == corev1.StorageMediumMemory && ed.SizeLimit == nil {
			continue
		}
		size := defaultEmptyDirSizeBytes
		if ed.SizeLimit != nil && ed.SizeLimit.Value() > 0 {
			size = uint64(ed.SizeLimit.Value())
			if size < minEmptyDirSizeBytes {
				size = minEmptyDirSizeBytes
			}
		}
		dk, err := p.client.Disks.Create(ctx, &diskpb.CreateRequest{
			Size: size,
			Described: &machinepb.Described{
				Name:   strPtr(podResourceName(pod) + "-vol-" + v.Name),
				Labels: &machinepb.Labels{Labels: labels},
			},
		})
		if err != nil {
			p.cleanupDisksBestEffort(diskIDs)
			return nil, nil, fmt.Errorf("create EmptyDir disk for volume %q: %w", v.Name, err)
		}
		diskIDs = append(diskIDs, dk.GetId())
		if !dk.GetReady() {
			if _, err := p.client.WaitForDiskReady(ctx, dk.GetId(), p.cfg.PollInterval); err != nil {
				p.cleanupDisksBestEffort(diskIDs)
				return nil, nil, fmt.Errorf("wait for EmptyDir disk %q: %w", dk.GetId(), err)
			}
		}
		blk := &machinepb.BlockDevice{
			Name: v.Name,
			Disk: dk.GetId(),
		}
		if mp := mountByVol[v.Name]; mp != "" {
			cleanMP, err := sanitizeGuestMountPath(mp)
			if err != nil {
				p.cleanupDisksBestEffort(diskIDs)
				return nil, nil, err
			}
			blk.MountAt = &cleanMP
		}
		devices = append(devices, &machinepb.Device{
			Kind: &machinepb.Device_Block{Block: blk},
		})
	}
	return devices, diskIDs, nil
}
