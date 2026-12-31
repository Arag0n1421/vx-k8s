package nodepool

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

// KubeClusterScaler implements ClusterScaler backed by client-go shared
// informers so scheduling pressure reads hit local memory cache instead of
// polling the Kubernetes API server.
type KubeClusterScaler struct {
	pool       string
	factory    informers.SharedInformerFactory
	podLister  corev1listers.PodLister
	nodeLister corev1listers.NodeLister
	podSynced  cache.InformerSynced
	nodeSynced cache.InformerSynced
}

// NewKubeClusterScaler constructs an informer-backed ClusterScaler for pool.
func NewKubeClusterScaler(client kubernetes.Interface, pool string, resync time.Duration) *KubeClusterScaler {
	factory := informers.NewSharedInformerFactory(client, resync)
	podInf := factory.Core().V1().Pods()
	nodeInf := factory.Core().V1().Nodes()
	return &KubeClusterScaler{
		pool:       pool,
		factory:    factory,
		podLister:  podInf.Lister(),
		nodeLister: nodeInf.Lister(),
		podSynced:  podInf.Informer().HasSynced,
		nodeSynced: nodeInf.Informer().HasSynced,
	}
}

// Start launches the informer goroutines and waits for initial cache sync.
func (k *KubeClusterScaler) Start(ctx context.Context) error {
	k.factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), k.podSynced, k.nodeSynced) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("nodepool: informer caches failed to sync")
	}
	return nil
}

// PendingPods counts unscheduled Pending pods whose PodScheduled condition is
// False with Reason=Unschedulable using the local informer cache.
func (k *KubeClusterScaler) PendingPods(_ context.Context) (int, error) {
	pods, err := k.podLister.List(labels.Everything())
	if err != nil {
		return 0, fmt.Errorf("list pods from informer cache: %w", err)
	}
	count := 0
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodPending || pod.Spec.NodeName != "" {
			continue
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
				count++
				break
			}
		}
	}
	return count, nil
}

// ReadyWorkers counts Ready nodes belonging to this pool from the informer cache.
func (k *KubeClusterScaler) ReadyWorkers(_ context.Context) (int, error) {
	sel := labels.SelectorFromSet(labels.Set{"virtax.dev/nodepool": k.pool})
	nodes, err := k.nodeLister.List(sel)
	if err != nil {
		return 0, fmt.Errorf("list nodes from informer cache: %w", err)
	}
	ready := 0
	for _, node := range nodes {
		for _, c := range node.Status.Conditions {
			if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
				ready++
				break
			}
		}
	}
	return ready, nil
}
