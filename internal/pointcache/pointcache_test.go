package pointcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleFlight20ConcurrentReplicas(t *testing.T) {
	c := New(Config{MaxEntries: 16, TTL: time.Minute, MaxLayerDepth: 8})

	var captures atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})

	const replicas = 20
	var wg sync.WaitGroup
	results := make([]Entry, replicas)
	errs := make([]error, replicas)

	for i := 0; i < replicas; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			e, _, err := c.GetOrCapture(context.Background(), "tpl_fastapi", func(ctx context.Context) (Entry, error) {
				if captures.Add(1) == 1 {
					close(started)
				}
				<-release
				return Entry{
					Key:     "tpl_fastapi",
					PointID: "pnt_warm0001",
					DiskID:  "dsk_base0001",
					Depth:   1,
				}, nil
			})
			results[idx] = e
			errs[idx] = err
		}(i)
	}

	<-started
	// Give waiters a moment to queue on the in-flight key.
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := captures.Load(); got != 1 {
		t.Fatalf("expected exactly 1 capture for %d concurrent replicas, got %d", replicas, got)
	}
	for i := 0; i < replicas; i++ {
		if errs[i] != nil {
			t.Fatalf("replica %d failed: %v", i, errs[i])
		}
		if results[i].PointID != "pnt_warm0001" {
			t.Fatalf("replica %d got point %q, want pnt_warm0001", i, results[i].PointID)
		}
	}

	stats := c.Stats()
	if stats.Captures != 1 {
		t.Errorf("stats.Captures = %d, want 1", stats.Captures)
	}
	if stats.CoalescedWaiters < 1 {
		t.Errorf("expected CoalescedWaiters >= 1, got %d", stats.CoalescedWaiters)
	}

	// Next lookup is a pure cache hit.
	e, hit, err := c.GetOrCapture(context.Background(), "tpl_fastapi", func(context.Context) (Entry, error) {
		return Entry{}, errors.New("should not be called on cache hit")
	})
	if err != nil || !hit || e.PointID != "pnt_warm0001" {
		t.Fatalf("cache hit failed: entry=%v hit=%v err=%v", e, hit, err)
	}
}

func TestWaiterCancellationDoesNotBlock(t *testing.T) {
	c := New(Config{})
	release := make(chan struct{})
	leaderStarted := make(chan struct{})

	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := c.GetOrCapture(context.Background(), "k1", func(ctx context.Context) (Entry, error) {
			close(leaderStarted)
			<-release
			return Entry{Key: "k1", PointID: "pnt_leader01", Depth: 1}, nil
		})
		leaderDone <- err
	}()

	<-leaderStarted
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, _, err := c.GetOrCapture(ctx, "k1", func(context.Context) (Entry, error) {
		return Entry{}, errors.New("waiter must not run capture")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter expected DeadlineExceeded, got %v", err)
	}

	close(release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader failed after waiter canceled: %v", err)
	}
}

func TestLRUTTLEvictionAndUnpin(t *testing.T) {
	now := time.Unix(1000, 0)
	var mu sync.Mutex
	var unpinned []string
	c := New(Config{
		MaxEntries: 2,
		TTL:        10 * time.Second,
		Now:        func() time.Time { return now },
		OnUnpin: func(_ context.Context, e Entry) error {
			mu.Lock()
			unpinned = append(unpinned, e.PointID)
			mu.Unlock()
			return nil
		},
	})

	c.Put(Entry{Key: "a", PointID: "pnt_aaaa0001", Depth: 1})
	c.Put(Entry{Key: "b", PointID: "pnt_bbbb0001", Depth: 1})
	// Touch "a" so "b" becomes LRU.
	if _, ok := c.Get("a"); !ok {
		t.Fatal("expected hit on a")
	}
	c.Put(Entry{Key: "c", PointID: "pnt_cccc0001", Depth: 1})

	if _, ok := c.Get("b"); ok {
		t.Fatal("expected b to be LRU-evicted")
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("expected a to remain cached")
	}

	// Advance past TTL and evict remaining entries.
	now = now.Add(15 * time.Second)
	if n := c.EvictExpired(); n != 2 {
		t.Fatalf("EvictExpired() = %d, want 2", n)
	}

	mu.Lock()
	gotUnpinned := len(unpinned)
	mu.Unlock()
	if gotUnpinned != 3 {
		t.Fatalf("expected 3 unpin callbacks, got %d (%v)", gotUnpinned, unpinned)
	}
}

func TestCoWDepthTrackingAndFlatten(t *testing.T) {
	var replaced []string
	c := New(Config{
		MaxLayerDepth: 8,
		OnUnpin: func(_ context.Context, e Entry) error {
			replaced = append(replaced, e.PointID)
			return nil
		},
	})

	c.Put(Entry{Key: "tpl_x", PointID: "pnt_depth008", Depth: 8})
	c.RecordMachineDepth("mch_deep", 8)
	if !c.WouldExceedDepth("mch_deep", 8) {
		t.Fatal("expected depth 8 machine to exceed maxLayerDepth=8 on next capture")
	}
	if c.WouldExceedDepth("mch_deep", 9) {
		t.Fatal("expected depth 8 machine to fit within maxLayerDepth=9")
	}

	flat, err := c.FlattenAndCapture(context.Background(), "tpl_x", 8, func(ctx context.Context) (Entry, error) {
		return Entry{Key: "tpl_x", PointID: "pnt_flat0001", DiskID: "dsk_flat0001", Depth: 1}, nil
	})
	if err != nil {
		t.Fatalf("FlattenAndCapture() failed: %v", err)
	}
	if flat.Depth != 1 || flat.PointID != "pnt_flat0001" {
		t.Fatalf("unexpected flattened entry: %+v", flat)
	}
	if len(replaced) != 1 || replaced[0] != "pnt_depth008" {
		t.Fatalf("expected old point pnt_depth008 to be unpinned on flatten, got %v", replaced)
	}
	if st := c.Stats(); st.Flattens != 1 {
		t.Fatalf("expected Flattens=1, got %d", st.Flattens)
	}
}

func TestSingleFlightLeaderPanicDoesNotDeadlock(t *testing.T) {
	c := New(Config{MaxEntries: 8, TTL: time.Minute})

	const waiters = 8
	started := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, waiters)

	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _, errs[idx] = c.GetOrCapture(context.Background(), "panic-key", func(context.Context) (Entry, error) {
				close(started)
				<-release
				panic("boom")
			})
		}(i)
	}
	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, err := range errs {
		if err == nil {
			t.Fatalf("waiter %d unexpectedly succeeded after leader panic", i)
		}
	}

	// Subsequent call must succeed normally instead of hanging forever.
	e, hit, err := c.GetOrCapture(context.Background(), "panic-key", func(context.Context) (Entry, error) {
		return Entry{Key: "panic-key", PointID: "pnt_recovered", Depth: 1}, nil
	})
	if err != nil || hit || e.PointID != "pnt_recovered" {
		t.Fatalf("recovery capture failed: e=%+v hit=%v err=%v", e, hit, err)
	}
}

func TestFlattenReRunsIfJoinedFlightExceedsMaxDepth(t *testing.T) {
	c := New(Config{MaxEntries: 8, TTL: time.Minute, MaxLayerDepth: 2})
	started := make(chan struct{})
	release := make(chan struct{})

	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := c.GetOrCapture(context.Background(), "deep-k", func(context.Context) (Entry, error) {
			close(started)
			<-release
			return Entry{Key: "deep-k", PointID: "pnt_deep0001", Depth: 5}, nil
		})
		leaderDone <- err
	}()

	<-started
	flatDone := make(chan Entry, 1)
	flatErr := make(chan error, 1)
	go func() {
		e, err := c.FlattenAndCapture(context.Background(), "deep-k", 2, func(context.Context) (Entry, error) {
			return Entry{Key: "deep-k", PointID: "pnt_flat0002", Depth: 1}, nil
		})
		flatDone <- e
		flatErr <- err
	}()

	time.Sleep(15 * time.Millisecond)
	close(release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader failed: %v", err)
	}
	if err := <-flatErr; err != nil {
		t.Fatalf("flatten failed: %v", err)
	}
	got := <-flatDone
	if got.PointID != "pnt_flat0002" || got.Depth != 1 {
		t.Fatalf("expected re-flattened depth-1 point, got %+v", got)
	}
}
