package reaper

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReaperIdleHibernateAndTouchActivity(t *testing.T) {
	var mu sync.Mutex
	now := time.Unix(2000, 0)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var hibernated []string
	var notified []string
	r := New(Config{
		ScanInterval:  10 * time.Millisecond,
		MaxConcurrent: 4,
		Now:           nowFn,
		Hibernate: func(_ context.Context, podKey, machineID string) error {
			mu.Lock()
			hibernated = append(hibernated, podKey+":"+machineID)
			mu.Unlock()
			return nil
		},
		OnHibernated: func(podKey, machineID string) {
			mu.Lock()
			notified = append(notified, podKey)
			mu.Unlock()
		},
	})

	r.Track("default/api-0", "mch_001", 30*time.Second)
	r.Track("default/api-1", "mch_002", 30*time.Second)

	advance(20 * time.Second)
	r.TouchActivity("default/api-1") // keep api-1 warm
	advance(15 * time.Second)        // api-0 idle 35s, api-1 idle 15s

	if n := r.ScanOnce(context.Background()); n != 1 {
		t.Fatalf("ScanOnce() = %d, want 1", n)
	}
	if !r.IsHibernated("default/api-0") {
		t.Fatal("expected default/api-0 to be hibernated")
	}
	if r.IsHibernated("default/api-1") {
		t.Fatal("expected default/api-1 to remain active")
	}

	// Repeated scan must not re-hibernate api-0.
	if n := r.ScanOnce(context.Background()); n != 0 {
		t.Fatalf("second ScanOnce() = %d, want 0", n)
	}

	// Waking resets idle timer.
	r.TouchActivity("default/api-0")
	if r.IsHibernated("default/api-0") {
		t.Fatal("expected TouchActivity to clear hibernated flag")
	}

	// Advance 20s: api-1 is now idle 35s, api-0 idle 20s.
	advance(20 * time.Second)
	if n := r.ScanOnce(context.Background()); n != 1 {
		t.Fatalf("third ScanOnce() = %d, want 1", n)
	}
	if !r.IsHibernated("default/api-1") {
		t.Fatal("expected default/api-1 to hibernate after 35s idle")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(hibernated) != 2 || len(notified) != 2 {
		t.Fatalf("hibernated=%v notified=%v", hibernated, notified)
	}
}

func TestReaperConcurrentTouchRaceSafety(t *testing.T) {
	var calls atomic.Int64
	r := New(Config{
		ScanInterval:  5 * time.Millisecond,
		MaxConcurrent: 4,
		Hibernate: func(ctx context.Context, podKey, machineID string) error {
			calls.Add(1)
			time.Sleep(2 * time.Millisecond)
			return nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := "default/hot"
			r.Track(key, "mch_hot", 5*time.Millisecond)
			for j := 0; j < 50; j++ {
				r.TouchActivity(key)
				if j%17 == 0 {
					r.MarkHibernated(key)
				}
				time.Sleep(time.Millisecond)
			}
		}(i)
	}
	wg.Wait()
	r.Untrack("default/hot")
	cancel()
	<-done
}

func TestReaperSkipsNotificationIfTouchedDuringHibernate(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var notified atomic.Int64

	now := time.Unix(5000, 0)
	r := New(Config{
		Now: func() time.Time { return now },
		Hibernate: func(ctx context.Context, podKey, machineID string) error {
			close(started)
			<-release
			return nil
		},
		OnHibernated: func(podKey, machineID string) {
			notified.Add(1)
		},
	})
	r.Track("ns/pod", "mch_1", 10*time.Second)
	now = now.Add(15 * time.Second)

	var wg sync.WaitGroup
	r.scanAsync(context.Background(), &wg)
	<-started
	r.TouchActivity("ns/pod")
	close(release)
	wg.Wait()

	if r.IsHibernated("ns/pod") {
		t.Fatal("pod touched during in-flight hibernate must not end up hibernated")
	}
	if notified.Load() != 0 {
		t.Fatalf("expected 0 OnHibernated callbacks after concurrent touch, got %d", notified.Load())
	}
}
