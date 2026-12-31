// Package pointcache provides a concurrency-safe, single-flight warm-Point
// cache with LRU/TTL eviction and automatic copy-on-write (CoW) layer-depth
// flattening for Virtax microVM checkpoints.
package pointcache

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxEntries bounds cached warm Points when unspecified.
	DefaultMaxEntries = 256
	// DefaultTTL sets the idle expiration for cached warm Points.
	DefaultTTL = 30 * time.Minute
	// DefaultMaxLayerDepth matches Virtax's verified CoW chain limit.
	DefaultMaxLayerDepth = 8
)

// Entry describes a pinned warm Virtax Point stored in the cache.
type Entry struct {
	Key        string
	PointID    string
	DiskID     string
	Depth      int
	PinnedOn   []string
	CreatedAt  time.Time
	LastUsedAt time.Time
}

// Clone returns a deep copy safe to inspect across goroutines.
func (e *Entry) Clone() Entry {
	if e == nil {
		return Entry{}
	}
	cp := *e
	if e.PinnedOn != nil {
		cp.PinnedOn = make([]string, len(e.PinnedOn))
		copy(cp.PinnedOn, e.PinnedOn)
	}
	return cp
}

// Stats exposes atomic cache observability counters.
type Stats struct {
	Hits             int64 `json:"hits"`
	Misses           int64 `json:"misses"`
	Captures         int64 `json:"captures"`
	Flattens         int64 `json:"flattens"`
	CoalescedWaiters int64 `json:"coalescedWaiters"`
	Evictions        int64 `json:"evictions"`
	Size             int   `json:"size"`
}

// CaptureFunc captures and pins a fresh Point (returning the resulting Entry).
type CaptureFunc func(ctx context.Context) (Entry, error)

// UnpinFunc releases a pinned Point on eviction or replacement. Errors are
// ignored by callers after logging because eviction must never block creation.
type UnpinFunc func(ctx context.Context, entry Entry) error

// Config configures a Cache instance.
type Config struct {
	MaxEntries    int
	TTL           time.Duration
	MaxLayerDepth int
	Now           func() time.Time
	OnUnpin       UnpinFunc
}

type cacheNode struct {
	entry Entry
	elem  *list.Element
}

type flight struct {
	done chan struct{}
	val  Entry
	err  error
}

// Cache caches pinned warm Virtax Points with context-aware single-flight
// coalescing, LRU/TTL eviction, and CoW lineage depth tracking.
type Cache struct {
	cfg Config

	mu        sync.Mutex
	entries   map[string]*cacheNode
	lru       *list.List // front = most recently used
	pointDep  map[string]int
	machDep   map[string]int
	inFlight  map[string]*flight
	onUnpin   UnpinFunc

	hits             atomic.Int64
	misses           atomic.Int64
	captures         atomic.Int64
	flattens         atomic.Int64
	coalescedWaiters atomic.Int64
	evictions        atomic.Int64
}

// New creates a new warm-Point Cache.
func New(cfg Config) *Cache {
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = DefaultMaxEntries
	}
	if cfg.TTL <= 0 {
		cfg.TTL = DefaultTTL
	}
	if cfg.MaxLayerDepth <= 0 {
		cfg.MaxLayerDepth = DefaultMaxLayerDepth
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Cache{
		cfg:      cfg,
		entries:  make(map[string]*cacheNode),
		lru:      list.New(),
		pointDep: make(map[string]int),
		machDep:  make(map[string]int),
		inFlight: make(map[string]*flight),
		onUnpin:  cfg.OnUnpin,
	}
}

// MaxLayerDepth returns the configured CoW chain depth limit.
func (c *Cache) MaxLayerDepth() int {
	return c.cfg.MaxLayerDepth
}

// Get looks up a live (non-expired) warm Point by template key.
func (c *Cache) Get(key string) (Entry, bool) {
	now := c.cfg.Now()
	c.mu.Lock()
	node, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		c.misses.Add(1)
		return Entry{}, false
	}
	if c.isExpiredLocked(node.entry, now) {
		evicted := c.removeNodeLocked(key, node)
		c.mu.Unlock()
		c.evictions.Add(1)
		c.invokeUnpin(evicted)
		c.misses.Add(1)
		return Entry{}, false
	}
	node.entry.LastUsedAt = now
	c.lru.MoveToFront(node.elem)
	out := node.entry.Clone()
	c.mu.Unlock()
	c.hits.Add(1)
	return out, true
}

// Put inserts or replaces a warm Point entry, evicting expired/LRU entries as
// needed. Existing replaced Points are unpinned asynchronously outside the lock.
func (c *Cache) Put(entry Entry) {
	if entry.Key == "" || entry.PointID == "" {
		return
	}
	now := c.cfg.Now()
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = now
	}
	entry.LastUsedAt = now

	var toUnpin []Entry
	c.mu.Lock()
	c.purgeExpiredLocked(now, &toUnpin)

	if prev, exists := c.entries[entry.Key]; exists {
		old := prev.entry.Clone()
		prev.entry = entry.Clone()
		c.lru.MoveToFront(prev.elem)
		if old.PointID != "" && old.PointID != entry.PointID {
			toUnpin = append(toUnpin, old)
		}
	} else {
		elem := c.lru.PushFront(entry.Key)
		c.entries[entry.Key] = &cacheNode{
			entry: entry.Clone(),
			elem:  elem,
		}
		for c.lru.Len() > c.cfg.MaxEntries {
			back := c.lru.Back()
			if back == nil {
				break
			}
			k := back.Value.(string)
			n := c.entries[k]
			toUnpin = append(toUnpin, c.removeNodeLocked(k, n))
			c.evictions.Add(1)
		}
	}
	if entry.Depth > 0 {
		c.pointDep[entry.PointID] = entry.Depth
	}
	c.mu.Unlock()

	for _, e := range toUnpin {
		c.invokeUnpin(e)
	}
}

// Delete removes key from the cache and triggers unpin cleanup if present.
func (c *Cache) Delete(key string) bool {
	c.mu.Lock()
	node, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return false
	}
	evicted := c.removeNodeLocked(key, node)
	c.mu.Unlock()
	c.invokeUnpin(evicted)
	return true
}

// GetOrCapture returns the cached Entry for key if valid, otherwise coalesces
// all concurrent callers for key onto a single invocation of capture.
//
// Unlike golang.org/x/sync/singleflight.Do, if a waiter's ctx is canceled it
// stops waiting immediately without blocking, and the leader uses its own ctx
// detached only from waiter cancellation (waiters do not cancel the leader).
//
// Returned bool is hit (true when satisfied directly from cache).
func (c *Cache) GetOrCapture(ctx context.Context, key string, capture CaptureFunc) (Entry, bool, error) {
	if key == "" {
		return Entry{}, false, errors.New("pointcache: key must not be empty")
	}
	if capture == nil {
		return Entry{}, false, errors.New("pointcache: capture func must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, false, err
	}

	now := c.cfg.Now()
	var expired []Entry

	c.mu.Lock()
	if node, ok := c.entries[key]; ok {
		if !c.isExpiredLocked(node.entry, now) {
			node.entry.LastUsedAt = now
			c.lru.MoveToFront(node.elem)
			out := node.entry.Clone()
			c.mu.Unlock()
			c.hits.Add(1)
			return out, true, nil
		}
		expired = append(expired, c.removeNodeLocked(key, node))
		c.evictions.Add(1)
	}

	// Join an existing in-flight capture for this template key.
	if fl, ok := c.inFlight[key]; ok {
		c.mu.Unlock()
		for _, e := range expired {
			c.invokeUnpin(e)
		}
		c.coalescedWaiters.Add(1)
		select {
		case <-fl.done:
			if fl.err != nil {
				return Entry{}, false, fl.err
			}
			return fl.val.Clone(), false, nil
		case <-ctx.Done():
			return Entry{}, false, ctx.Err()
		}
	}

	// Become the single-flight leader for this key.
	fl := &flight{done: make(chan struct{})}
	c.inFlight[key] = fl
	c.mu.Unlock()

	for _, e := range expired {
		c.invokeUnpin(e)
	}
	c.misses.Add(1)

	entry, err := func() (res Entry, retErr error) {
		defer func() {
			if r := recover(); r != nil {
				retErr = fmt.Errorf("pointcache: capture panic for %q: %v", key, r)
			}
		}()
		return capture(ctx)
	}()
	if err == nil {
		if entry.Key == "" {
			entry.Key = key
		}
		if entry.PointID == "" {
			err = fmt.Errorf("pointcache: capture for %q returned empty PointID", key)
		} else {
			c.captures.Add(1)
			c.Put(entry)
		}
	}

	fl.val = entry.Clone()
	fl.err = err

	c.mu.Lock()
	delete(c.inFlight, key)
	close(fl.done)
	c.mu.Unlock()

	if err != nil {
		return Entry{}, false, err
	}
	return entry.Clone(), false, nil
}

// FlattenAndCapture replaces key's cached Point using flattenFn (which must
// boot a clean depth-0 base VM and capture a fresh depth-1 Point) whenever the
// source lineage would exceed maxLayerDepth. Concurrent callers for the same
// key coalesce onto a single flatten operation.
func (c *Cache) FlattenAndCapture(ctx context.Context, key string, maxLayerDepth int, flattenFn CaptureFunc) (Entry, error) {
	if key == "" {
		return Entry{}, errors.New("pointcache: key must not be empty")
	}
	if flattenFn == nil {
		return Entry{}, errors.New("pointcache: flatten func must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	if maxLayerDepth <= 0 {
		maxLayerDepth = c.cfg.MaxLayerDepth
	}

	for {
		c.mu.Lock()
		fl, joining := c.inFlight[key]
		if !joining {
			fl = &flight{done: make(chan struct{})}
			c.inFlight[key] = fl
		}
		c.mu.Unlock()

		if joining {
			c.coalescedWaiters.Add(1)
			select {
			case <-fl.done:
				if fl.err != nil {
					return Entry{}, fl.err
				}
				// If we joined an in-flight GetOrCapture that produced a deep
				// entry above maxLayerDepth, loop and run our own flatten.
				if fl.val.Depth > maxLayerDepth {
					continue
				}
				return fl.val.Clone(), nil
			case <-ctx.Done():
				return Entry{}, ctx.Err()
			}
		}

		entry, err := func() (res Entry, retErr error) {
			defer func() {
				if r := recover(); r != nil {
					retErr = fmt.Errorf("pointcache: flatten panic for %q: %v", key, r)
				}
			}()
			return flattenFn(ctx)
		}()
		if err == nil {
			if entry.Key == "" {
				entry.Key = key
			}
			if entry.PointID == "" {
				err = fmt.Errorf("pointcache: flatten for %q returned empty PointID", key)
			} else if entry.Depth > maxLayerDepth {
				err = fmt.Errorf("pointcache: flattened point %q depth %d exceeds limit %d", entry.PointID, entry.Depth, maxLayerDepth)
			} else {
				c.flattens.Add(1)
				c.captures.Add(1)
				c.Put(entry)
			}
		}

		fl.val = entry.Clone()
		fl.err = err

		c.mu.Lock()
		delete(c.inFlight, key)
		close(fl.done)
		c.mu.Unlock()
		if err != nil {
			return Entry{}, err
		}
		return entry.Clone(), nil
	}
}

// RecordPointDepth records the CoW lineage depth of a Virtax Point.
func (c *Cache) RecordPointDepth(pointID string, depth int) {
	if pointID == "" {
		return
	}
	c.mu.Lock()
	c.pointDep[pointID] = depth
	c.mu.Unlock()
}

// PointDepth returns the tracked CoW lineage depth of a Point.
func (c *Cache) PointDepth(pointID string) (int, bool) {
	c.mu.Lock()
	d, ok := c.pointDep[pointID]
	c.mu.Unlock()
	return d, ok
}

// RemovePoint clears tracked lineage depth for a removed Point.
func (c *Cache) RemovePoint(pointID string) {
	if pointID == "" {
		return
	}
	c.mu.Lock()
	delete(c.pointDep, pointID)
	c.mu.Unlock()
}

// RecordMachineDepth records the CoW lineage depth of a Virtax machine.
func (c *Cache) RecordMachineDepth(machineID string, depth int) {
	if machineID == "" {
		return
	}
	c.mu.Lock()
	c.machDep[machineID] = depth
	c.mu.Unlock()
}

// RemoveMachine clears tracked lineage depth when a machine is deleted.
func (c *Cache) RemoveMachine(machineID string) {
	c.mu.Lock()
	delete(c.machDep, machineID)
	c.mu.Unlock()
}

// MachineDepth returns the tracked CoW lineage depth of a machine.
func (c *Cache) MachineDepth(machineID string) (int, bool) {
	c.mu.Lock()
	d, ok := c.machDep[machineID]
	c.mu.Unlock()
	return d, ok
}

// WouldExceedDepth reports whether capturing a new Point from machineID would
// exceed maxLayerDepth (defaulting to the cache's configured limit).
func (c *Cache) WouldExceedDepth(machineID string, maxLayerDepth int) bool {
	if maxLayerDepth <= 0 {
		maxLayerDepth = c.cfg.MaxLayerDepth
	}
	c.mu.Lock()
	d := c.machDep[machineID]
	c.mu.Unlock()
	return d+1 > maxLayerDepth
}

// EvictExpired removes all expired entries immediately and triggers unpin hooks.
func (c *Cache) EvictExpired() int {
	var toUnpin []Entry
	now := c.cfg.Now()
	c.mu.Lock()
	c.purgeExpiredLocked(now, &toUnpin)
	c.mu.Unlock()
	for _, e := range toUnpin {
		c.invokeUnpin(e)
	}
	return len(toUnpin)
}

// Stats returns a snapshot of cache counters.
func (c *Cache) Stats() Stats {
	c.mu.Lock()
	size := len(c.entries)
	c.mu.Unlock()
	return Stats{
		Hits:             c.hits.Load(),
		Misses:           c.misses.Load(),
		Captures:         c.captures.Load(),
		Flattens:         c.flattens.Load(),
		CoalescedWaiters: c.coalescedWaiters.Load(),
		Evictions:        c.evictions.Load(),
		Size:             size,
	}
}

func (c *Cache) isExpiredLocked(e Entry, now time.Time) bool {
	return now.Sub(e.LastUsedAt) >= c.cfg.TTL
}

func (c *Cache) purgeExpiredLocked(now time.Time, out *[]Entry) {
	for el := c.lru.Back(); el != nil; {
		prev := el.Prev()
		k := el.Value.(string)
		n := c.entries[k]
		if c.isExpiredLocked(n.entry, now) {
			*out = append(*out, c.removeNodeLocked(k, n))
			c.evictions.Add(1)
		}
		el = prev
	}
}

func (c *Cache) removeNodeLocked(key string, node *cacheNode) Entry {
	c.lru.Remove(node.elem)
	delete(c.entries, key)
	return node.entry.Clone()
}

func (c *Cache) invokeUnpin(e Entry) {
	if c.onUnpin == nil || e.PointID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.onUnpin(ctx, e)
}
