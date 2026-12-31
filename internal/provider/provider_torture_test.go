package provider

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"github.com/Arag0n1421/vx-k8s/internal/mockvirtax"
	corev1 "k8s.io/api/core/v1"
)

func TestProviderConcurrencyTorture50Ops(t *testing.T) {
	srv := mockvirtax.NewBufconnServer(
		mockvirtax.WithLatencyProfile(mockvirtax.ProfileBareMetal.Scale(0.01)),
	)
	defer srv.Close()

	client, err := srv.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p, err := New(Config{
		Client:            client,
		Zone:              "torture",
		PollInterval:      2 * time.Millisecond,
		ReaperInterval:    10 * time.Millisecond,
		ReconcileInterval: 50 * time.Millisecond,
		EventWorkers:      4,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var reaperWG sync.WaitGroup
	reaperWG.Add(1)
	go func() {
		defer reaperWG.Done()
		p.RunReaper(ctx)
	}()
	p.NotifyPods(ctx, func(_ *corev1.Pod) {})

	// Background stream dropper simulating flaky Raft watch connections.
	dropStop := make(chan struct{})
	var dropWG sync.WaitGroup
	dropWG.Add(1)
	go func() {
		defer dropWG.Done()
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-dropStop:
				return
			case <-ticker.C:
				srv.Faults.DropActiveEventsStreams()
			}
		}
	}()

	const workers = 50
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ns := "torture"
			name := fmt.Sprintf("pod-%02d", idx%12) // force heavy collisions on same pod keys!
			img := fmt.Sprintf("ghcr.io/demo/svc-%d:v1", idx%3)
			pod := newTestPod(ns, name, img, map[string]string{
				annotations.CheckpointOnReady: "true",
				annotations.HibernateAfter:    "5s",
			})

			switch idx % 5 {
			case 0:
				_ = p.CreatePod(ctx, pod)
				p.TouchActivity(ns, name)
				_, _ = p.GetPodStatus(ctx, ns, name)
			case 1:
				_ = p.CreatePod(ctx, pod)
				mv := pod.DeepCopy()
				mv.Annotations[annotations.LiveMove] = "worker-2"
				_ = p.UpdatePod(ctx, mv)
				mv2 := pod.DeepCopy()
				mv2.Annotations[annotations.LiveMove] = "worker-1"
				_ = p.UpdatePod(ctx, mv2)
			case 2:
				_ = p.DeletePod(ctx, pod)
				_ = p.CreatePod(ctx, pod)
				_ = p.DeletePod(ctx, pod)
			case 3:
				p.TouchActivity(ns, name)
				mv := pod.DeepCopy()
				mv.Annotations[annotations.LiveMove] = "worker-2"
				_ = p.UpdatePod(ctx, mv)
				_, _ = p.GetPod(ctx, ns, name)
			case 4:
				_ = p.CreatePod(ctx, pod)
				p.TouchActivity(ns, name)
				_ = p.DeletePod(ctx, pod)
			}
		}(i)
	}
	wg.Wait()

	close(dropStop)
	dropWG.Wait()
	cancel()
	p.Wait()
	reaperWG.Wait()

	p.mu.RLock()
	inFlight := len(p.inFlightCreate)
	p.mu.RUnlock()
	if inFlight != 0 {
		t.Fatalf("expected 0 leftover inFlightCreate entries, got %d", inFlight)
	}
}
