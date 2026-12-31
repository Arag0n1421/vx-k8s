package nodepool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const defaultDrainPollInterval = 250 * time.Millisecond

// NodeDrainer cordons/drains a Kubernetes node prior to hibernation and
// uncordons it after wake.
type NodeDrainer interface {
	CordonAndDrain(ctx context.Context, nodeName string, graceTimeout time.Duration) error
	Uncordon(ctx context.Context, nodeName string) error
}

// DrainerOption customizes a K8sNodeDrainer.
type DrainerOption func(*K8sNodeDrainer)

// WithDrainPollInterval sets how frequently eviction completion is polled.
func WithDrainPollInterval(d time.Duration) DrainerOption {
	return func(dr *K8sNodeDrainer) {
		if d > 0 {
			dr.pollInterval = d
		}
	}
}

// WithDrainLogger configures structured logging for drain operations.
func WithDrainLogger(l *slog.Logger) DrainerOption {
	return func(dr *K8sNodeDrainer) {
		if l != nil {
			dr.logger = l
		}
	}
}

// K8sNodeDrainer implements NodeDrainer using client-go StrategicMergePatch
// and policy/v1 Eviction APIs.
type K8sNodeDrainer struct {
	client       kubernetes.Interface
	pollInterval time.Duration
	logger       *slog.Logger
}

// NewK8sNodeDrainer constructs a K8sNodeDrainer backed by client.
func NewK8sNodeDrainer(client kubernetes.Interface, opts ...DrainerOption) *K8sNodeDrainer {
	d := &K8sNodeDrainer{
		client:       client,
		pollInterval: defaultDrainPollInterval,
		logger:       slog.New(slog.DiscardHandler),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// CordonAndDrain marks nodeName unschedulable, evicts non-DaemonSet,
// non-mirror, non-terminal pods via policyv1.Eviction, and waits until they
// disappear or graceTimeout elapses.
func (d *K8sNodeDrainer) CordonAndDrain(ctx context.Context, nodeName string, graceTimeout time.Duration) error {
	if d.client == nil {
		return errors.New("nodepool: k8s client is nil")
	}
	if nodeName == "" {
		return errors.New("nodepool: node name is required for drain")
	}
	if graceTimeout <= 0 {
		graceTimeout = 30 * time.Second
	}

	drainCtx, cancel := context.WithTimeout(ctx, graceTimeout)
	defer cancel()

	if err := d.setUnschedulable(drainCtx, nodeName, true); err != nil {
		return fmt.Errorf("cordon node %q: %w", nodeName, err)
	}

	podList, err := d.client.CoreV1().Pods("").List(drainCtx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + nodeName,
	})
	if err != nil {
		return fmt.Errorf("list pods on node %q: %w", nodeName, err)
	}

	type podRef struct {
		namespace string
		name      string
	}
	var toWait []podRef
	for i := range podList.Items {
		pod := &podList.Items[i]
		// Defensive check for clients (such as fake.Clientset) that may not filter FieldSelector.
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if shouldSkipPodOnDrain(pod) {
			continue
		}
		eviction := &policyv1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pod.Name,
				Namespace: pod.Namespace,
			},
		}
		if err := d.client.PolicyV1().Evictions(pod.Namespace).Evict(drainCtx, eviction); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("evict pod %s/%s on node %q: %w", pod.Namespace, pod.Name, nodeName, err)
		}
		toWait = append(toWait, podRef{namespace: pod.Namespace, name: pod.Name})
	}

	if len(toWait) == 0 {
		return nil
	}

	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	remaining := toWait
	for {
		next := remaining[:0]
		for _, ref := range remaining {
			_, err := d.client.CoreV1().Pods(ref.namespace).Get(drainCtx, ref.name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("wait for evicted pod %s/%s: %w", ref.namespace, ref.name, err)
			}
			next = append(next, ref)
		}
		remaining = next
		if len(remaining) == 0 {
			d.logger.Info("drained node before hibernation", slog.String("node", nodeName), slog.Int("evicted", len(toWait)))
			return nil
		}
		select {
		case <-drainCtx.Done():
			return fmt.Errorf("drain timeout after %s on node %q with %d pod(s) still terminating: %w",
				graceTimeout, nodeName, len(remaining), drainCtx.Err())
		case <-ticker.C:
		}
	}
}

// Uncordons nodeName by clearing spec.unschedulable.
func (d *K8sNodeDrainer) Uncordon(ctx context.Context, nodeName string) error {
	if d.client == nil {
		return errors.New("nodepool: k8s client is nil")
	}
	if nodeName == "" {
		return errors.New("nodepool: node name is required for uncordon")
	}
	if err := d.setUnschedulable(ctx, nodeName, false); err != nil {
		return fmt.Errorf("uncordon node %q: %w", nodeName, err)
	}
	return nil
}

func (d *K8sNodeDrainer) setUnschedulable(ctx context.Context, nodeName string, unschedulable bool) error {
	patch := map[string]any{
		"spec": map[string]any{
			"unschedulable": unschedulable,
		},
	}
	payload, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = d.client.CoreV1().Nodes().Patch(ctx, nodeName, types.StrategicMergePatchType, payload, metav1.PatchOptions{})
	return err
}

func shouldSkipPodOnDrain(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	if pod.Annotations != nil && pod.Annotations[corev1.MirrorPodAnnotationKey] != "" {
		return true
	}
	if owner := metav1.GetControllerOf(pod); owner != nil && owner.Kind == "DaemonSet" {
		return true
	}
	return false
}
