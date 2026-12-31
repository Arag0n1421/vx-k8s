package virtax

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	fspb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/fs"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
)

const (
	defaultPollInterval   = 25 * time.Millisecond
	defaultWatchInitDelay = 50 * time.Millisecond
	defaultWatchMaxDelay  = 5 * time.Second
	defaultStdinChunkSize = 32 * 1024
)

// CreateFromPointRequest configures Client.CreateFromPoint.
type CreateFromPointRequest struct {
	// PointID is the source Virtax point (pnt_...) to fork from.
	PointID string
	// DiskID is an existing writable boot disk copied from the point's disk.
	// Either DiskID or CopyFromDiskID must be set.
	DiskID string
	// CopyFromDiskID instructs CreateFromPoint to copy this disk first via
	// Disk.Copy before calling Machine.Create.
	CopyFromDiskID string
	// CleanupDiskOnFailure deletes the newly copied disk if Machine.Create fails.
	// Only applies when CopyFromDiskID was used.
	CleanupDiskOnFailure bool
	// Name, Labels, and Tags describe the forked machine.
	Name   string
	Labels map[string]string
	Tags   []string
	// Devices attaches optional extra block or network devices.
	Devices []*machinepb.Device
	// On optionally pins initial placement to a specific worker name.
	On string
}

// CreateFromPoint forks a new machine from a Virtax Point. If CopyFromDiskID is
// supplied, it first performs a copy-on-write Disk.Copy to obtain a writable
// boot disk.
func (c *Client) CreateFromPoint(ctx context.Context, req CreateFromPointRequest) (*clusterpb.Placed, error) {
	if c == nil || c.Machines == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if req.PointID == "" {
		return nil, fmt.Errorf("%w: PointID is required", ErrInvalidArgument)
	}
	if req.DiskID == "" && req.CopyFromDiskID == "" {
		return nil, fmt.Errorf("%w: either DiskID or CopyFromDiskID is required", ErrInvalidArgument)
	}

	diskID := req.DiskID
	copiedDisk := false
	if diskID == "" {
		if c.Disks == nil {
			return nil, fmt.Errorf("%w: Disks client not initialized", ErrInvalidArgument)
		}
		var copyDesc *machinepb.Described
		if req.Name != "" || len(req.Labels) > 0 || len(req.Tags) > 0 {
			diskName := ""
			if req.Name != "" {
				diskName = req.Name + "-boot"
			}
			copyDesc = buildDescribed(diskName, req.Labels, req.Tags)
		}
		disk, err := c.Disks.Copy(ctx, &diskpb.CopyRequest{
			Disk:      req.CopyFromDiskID,
			Described: copyDesc,
		})
		if err != nil {
			return nil, fmt.Errorf("copy disk %q for point %q: %w", req.CopyFromDiskID, req.PointID, err)
		}
		if disk == nil || disk.GetId() == "" {
			return nil, fmt.Errorf("copy disk %q returned empty disk id", req.CopyFromDiskID)
		}
		diskID = disk.GetId()
		copiedDisk = true
		if !disk.GetReady() {
			if _, waitErr := c.WaitForDiskReady(ctx, diskID, defaultPollInterval); waitErr != nil {
				if req.CleanupDiskOnFailure {
					cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					_, _ = c.Disks.Remove(cleanupCtx, &diskpb.RemoveRequest{Disk: diskID}, WithIdempotentCall())
					cancel()
				}
				return nil, fmt.Errorf("wait for copied disk %q (point %q): %w", diskID, req.PointID, waitErr)
			}
		}
	}

	createReq := &machinecontrolpb.CreateRequest{
		Start: &machinepb.Start{
			From: &machinepb.Start_Point{
				Point: &machinepb.FromPoint{
					Point: req.PointID,
					Disk:  diskID,
				},
			},
		},
		Described: buildDescribed(req.Name, req.Labels, req.Tags),
		Devices:   req.Devices,
	}
	if req.On != "" {
		on := req.On
		createReq.On = &on
	}

	placed, err := c.Machines.Create(ctx, createReq)
	if err != nil {
		if copiedDisk && req.CleanupDiskOnFailure {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_, delErr := c.Disks.Remove(cleanupCtx, &diskpb.RemoveRequest{Disk: diskID}, WithIdempotentCall())
			cancel()
			if delErr != nil {
				c.logger.Warn("failed to clean up copied disk after CreateFromPoint failure",
					slog.String("disk_id", diskID),
					slog.Any("error", delErr),
				)
			}
		}
		return nil, fmt.Errorf("create machine from point %q (disk %q): %w", req.PointID, diskID, err)
	}
	if placed == nil {
		return nil, fmt.Errorf("create machine from point %q: server returned nil machine", req.PointID)
	}
	return placed, nil
}

// WaitForDiskReady polls Disk.Get until diskID reports Ready==true, fails if
// Disk.Failed is populated, or stops when ctx is canceled/expired. Live Virtax
// clusters return immediately from Disk.FromImage / Disk.Copy while the image
// layer is still being materialized; calling Machine.Create before Ready==true
// returns FailedPrecondition ("it is still being made").
func (c *Client) WaitForDiskReady(ctx context.Context, diskID string, pollInterval time.Duration) (*machinepb.Disk, error) {
	if c == nil || c.Disks == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if diskID == "" {
		return nil, fmt.Errorf("%w: diskID is required", ErrInvalidArgument)
	}
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}

	for {
		dk, err := c.Disks.Get(ctx, &diskpb.GetRequest{Disk: diskID})
		if err != nil {
			return nil, fmt.Errorf("get disk %q: %w", diskID, err)
		}
		if dk == nil {
			return nil, fmt.Errorf("get disk %q: server returned nil disk", diskID)
		}
		if dk.Failed != nil && *dk.Failed != "" {
			return nil, fmt.Errorf("%w: disk %s failed: %s", ErrPreconditionFailed, diskID, *dk.Failed)
		}
		if dk.GetReady() {
			return dk, nil
		}
		if err := sleepWithContext(ctx, pollInterval); err != nil {
			return nil, fmt.Errorf("wait for disk %q ready: %w", diskID, err)
		}
	}
}

// CaptureAndPinRequest configures Client.CaptureAndPinPoint.
type CaptureAndPinRequest struct {
	// MachineID identifies the running machine to capture into a Point.
	MachineID string
	// Name, Labels, and Tags describe the captured Point.
	Name   string
	Labels map[string]string
	Tags   []string
	// PinOn lists worker names to pin the Point on. Empty pins on every worker
	// matching the Point's architecture.
	PinOn []string
	// SkipWaitReady skips polling Point.Get for Ready==true before calling Pin.
	SkipWaitReady bool
	// PollInterval sets how frequently Point.Get is polled while waiting for ready.
	PollInterval time.Duration
}

// CaptureAndPinPoint captures a running machine into a Virtax Point, waits for
// the point to become ready (unless SkipWaitReady is true), and pins it to
// worker local storage for zero-pool-fetch clones.
func (c *Client) CaptureAndPinPoint(ctx context.Context, req CaptureAndPinRequest) (*machinepb.Point, error) {
	if c == nil || c.Machines == nil || c.Points == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if req.MachineID == "" {
		return nil, fmt.Errorf("%w: MachineID is required", ErrInvalidArgument)
	}

	pt, err := c.Machines.Capture(ctx, &machinecontrolpb.CaptureRequest{
		Machine:   req.MachineID,
		Described: buildDescribed(req.Name, req.Labels, req.Tags),
	})
	if err != nil {
		return nil, fmt.Errorf("capture machine %q: %w", req.MachineID, err)
	}
	if pt == nil || pt.GetId() == "" {
		return nil, fmt.Errorf("capture machine %q: server returned empty point", req.MachineID)
	}

	if !req.SkipWaitReady && !pt.GetReady() {
		if pt.Failed != nil && *pt.Failed != "" {
			return nil, fmt.Errorf("%w: point %s failed: %s", ErrPreconditionFailed, pt.GetId(), *pt.Failed)
		}
		interval := req.PollInterval
		if interval <= 0 {
			interval = defaultPollInterval
		}
		for {
			if pt.Failed != nil && *pt.Failed != "" {
				return nil, fmt.Errorf("%w: point %s failed: %s", ErrPreconditionFailed, pt.GetId(), *pt.Failed)
			}
			if pt.GetReady() {
				break
			}
			if err := sleepWithContext(ctx, interval); err != nil {
				return nil, fmt.Errorf("wait for point %q ready: %w", pt.GetId(), err)
			}
			pt, err = c.Points.Get(ctx, &pointpb.GetRequest{Point: pt.GetId()})
			if err != nil {
				return nil, fmt.Errorf("poll point %q: %w", pt.GetId(), err)
			}
		}
	} else if !req.SkipWaitReady && pt.Failed != nil && *pt.Failed != "" {
		return nil, fmt.Errorf("%w: point %s failed: %s", ErrPreconditionFailed, pt.GetId(), *pt.Failed)
	}

	// Point.Pin is idempotent for a given worker target set; retry transient
	// errors so a committed Capture never leaks an unpinned orphan Point.
	pinned, err := c.Points.Pin(ctx, &pointpb.PinRequest{
		Point: pt.GetId(),
		On:    req.PinOn,
	}, WithIdempotentCall())
	if err != nil {
		return nil, fmt.Errorf("pin point %q: %w", pt.GetId(), err)
	}
	if pinned == nil {
		return nil, fmt.Errorf("pin point %q: server returned nil point", pt.GetId())
	}
	return pinned, nil
}

// WaitForPhase waits until machineID reaches target phase or ctx is
// canceled/expired. When Cluster Events is available it opens a scoped
// Cluster/Events stream (Machine=machineID, Follow=true) raced against a
// conservative fallback poll (max(pollInterval*20, 250ms)) instead of polling
// Machines.Get aggressively.
func (c *Client) WaitForPhase(ctx context.Context, machineID string, target machinepb.Phase, pollInterval time.Duration) (*clusterpb.Placed, error) {
	return c.waitForPhaseWithGuard(ctx, machineID, target, pollInterval, nil)
}

func (c *Client) waitForPhaseWithGuard(
	ctx context.Context,
	machineID string,
	target machinepb.Phase,
	pollInterval time.Duration,
	abort func(*clusterpb.Placed) error,
) (*clusterpb.Placed, error) {
	if c == nil || c.Machines == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}

	check := func() (*clusterpb.Placed, bool, error) {
		m, err := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
		if err != nil {
			return nil, false, fmt.Errorf("get machine %q while waiting for %s: %w", machineID, target, err)
		}
		if m == nil {
			return nil, false, fmt.Errorf("get machine %q: server returned nil machine", machineID)
		}
		if m.GetPhase() == target {
			return m, true, nil
		}
		if abort != nil {
			if aErr := abort(m); aErr != nil {
				return nil, false, aErr
			}
		}
		return m, false, nil
	}

	// Fast path: instant completion if already at target phase (1 RPC, 0 streams).
	last, done, err := check()
	if err != nil || done {
		return last, err
	}

	// Fallback-only path when Cluster client is absent.
	if c.Cluster == nil {
		for {
			if err := sleepWithContext(ctx, pollInterval); err != nil {
				return nil, fmt.Errorf("wait for machine %q phase %s (current %s): %w", machineID, target, last.GetPhase(), err)
			}
			last, done, err = check()
			if err != nil || done {
				return last, err
			}
		}
	}

	fallbackInterval := pollInterval * 20
	if fallbackInterval < 250*time.Millisecond {
		fallbackInterval = 250 * time.Millisecond
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	wakeCh := make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		follow := true
		req := &clustercontrolpb.EventsRequest{
			Follow:  &follow,
			Machine: &machineID,
		}
		stream, sErr := c.Cluster.Events(streamCtx, req)
		if sErr != nil {
			return
		}
		for {
			ev, recvErr := stream.Recv()
			if recvErr != nil {
				return
			}
			if ev == nil {
				continue
			}
			relevant := false
			switch w := ev.GetWhat().(type) {
			case *clustercontrolpb.Event_MachinePhase:
				if w.MachinePhase.GetTo() == target || abort != nil {
					relevant = true
				}
			case *clustercontrolpb.Event_MachineRemoved:
				relevant = true
			case *clustercontrolpb.Event_MachineCalledOff:
				if abort != nil {
					relevant = true
				}
			}
			if !relevant {
				continue
			}
			select {
			case wakeCh <- struct{}{}:
			default:
			}
		}
	}()
	defer func() {
		cancelStream()
		wg.Wait()
	}()

	ticker := time.NewTicker(fallbackInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for machine %q phase %s (current %s): %w", machineID, target, last.GetPhase(), ctx.Err())
		case <-wakeCh:
		case <-ticker.C:
		}
		last, done, err = check()
		if err != nil || done {
			return last, err
		}
	}
}

// HibernateAndWait hibernates a running machine and waits until it reaches
// PHASE_HIBERNATED. If the machine is already hibernated (including concurrently
// between Get and Hibernate), it returns it without failing.
func (c *Client) HibernateAndWait(ctx context.Context, machineID string, pollInterval time.Duration) (*clusterpb.Placed, error) {
	if c == nil || c.Machines == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}

	cur, err := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
	if err != nil {
		return nil, fmt.Errorf("get machine %q before hibernate: %w", machineID, err)
	}
	if cur.GetPhase() == machinepb.Phase_PHASE_HIBERNATED {
		return cur, nil
	}
	if cur.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		return nil, fmt.Errorf("%w: cannot hibernate machine %q in phase %s", ErrInvalidPhase, machineID, cur.GetPhase())
	}
	prevCalledOffAt := calledOffTime(cur)

	if _, err := c.Machines.Hibernate(ctx, &machinecontrolpb.HibernateRequest{Machine: machineID}); err != nil {
		if IsPreconditionFailed(err) {
			if recheck, rErr := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID}); rErr == nil && recheck.GetPhase() == machinepb.Phase_PHASE_HIBERNATED {
				return recheck, nil
			}
		}
		return nil, fmt.Errorf("hibernate machine %q: %w", machineID, err)
	}
	return c.waitForPhaseWithGuard(ctx, machineID, machinepb.Phase_PHASE_HIBERNATED, pollInterval, func(m *clusterpb.Placed) error {
		if m.GetPhase() == machinepb.Phase_PHASE_STOPPED || m.GetPhase() == machinepb.Phase_PHASE_PAUSED {
			return fmt.Errorf("%w: machine %q entered %s while hibernating", ErrInvalidPhase, machineID, m.GetPhase())
		}
		if co := m.GetCalledOff(); co != nil && co.GetDoing() == clusterpb.Doing_DOING_HIBERNATION && calledOffTime(m).After(prevCalledOffAt) {
			return fmt.Errorf("%w: hibernation of %q called off: %s", ErrPreconditionFailed, machineID, co.GetWhy())
		}
		return nil
	})
}

// WakeAndWait wakes a hibernated machine and waits until it reaches
// PHASE_RUNNING. If the machine is already running (including concurrently woken
// by a Virtax Host ingress request), it returns it without failing.
func (c *Client) WakeAndWait(ctx context.Context, machineID string, pollInterval time.Duration) (*clusterpb.Placed, error) {
	if c == nil || c.Machines == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}

	cur, err := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
	if err != nil {
		return nil, fmt.Errorf("get machine %q before wake: %w", machineID, err)
	}
	if cur.GetPhase() == machinepb.Phase_PHASE_RUNNING {
		return cur, nil
	}
	if cur.GetPhase() != machinepb.Phase_PHASE_HIBERNATED {
		return nil, fmt.Errorf("%w: cannot wake machine %q in phase %s", ErrInvalidPhase, machineID, cur.GetPhase())
	}
	prevCalledOffAt := calledOffTime(cur)

	if _, err := c.Machines.Wake(ctx, &machinecontrolpb.WakeRequest{Machine: machineID}); err != nil {
		if IsPreconditionFailed(err) {
			if recheck, rErr := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID}); rErr == nil && recheck.GetPhase() == machinepb.Phase_PHASE_RUNNING {
				return recheck, nil
			}
		}
		return nil, fmt.Errorf("wake machine %q: %w", machineID, err)
	}
	return c.waitForPhaseWithGuard(ctx, machineID, machinepb.Phase_PHASE_RUNNING, pollInterval, func(m *clusterpb.Placed) error {
		if m.GetPhase() == machinepb.Phase_PHASE_STOPPED {
			return fmt.Errorf("%w: machine %q stopped while waking", ErrInvalidPhase, machineID)
		}
		if co := m.GetCalledOff(); co != nil && co.GetDoing() == clusterpb.Doing_DOING_START && calledOffTime(m).After(prevCalledOffAt) {
			return fmt.Errorf("%w: wake of %q called off: %s", ErrPreconditionFailed, machineID, co.GetWhy())
		}
		return nil
	})
}

func calledOffTime(m *clusterpb.Placed) time.Time {
	if co := m.GetCalledOff(); co != nil && co.GetAt() != nil {
		return co.GetAt().AsTime()
	}
	return time.Time{}
}

// LiveMoveResult captures timing and progress details from a live migration.
type LiveMoveResult struct {
	Placed        *clusterpb.Placed
	FromNode      string
	ToNode        string
	TotalDuration time.Duration
	PauseDuration time.Duration
	Rounds        uint32
	Progress      []*machinecontrolpb.MoveProgress
}

// LiveMoveAndMeasure initiates a live migration via Machine.Move while
// concurrently subscribing to Machine.Moving to capture copy rounds and the
// reported switch-over pause duration (HeldStill).
func (c *Client) LiveMoveAndMeasure(ctx context.Context, machineID, targetNode string, maxPause time.Duration) (*LiveMoveResult, error) {
	if c == nil || c.Machines == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}

	before, err := c.Machines.Get(ctx, &machinecontrolpb.GetRequest{Machine: machineID})
	if err != nil {
		return nil, fmt.Errorf("get machine %q before move: %w", machineID, err)
	}

	moveCtx, cancelMove := context.WithCancel(ctx)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		progress []*machinecontrolpb.MoveProgress
		doneCh   = make(chan struct{})
	)

	// Best-effort subscription to Machine.Moving before issuing Move so we do
	// not miss the switch-over progress frame.
	if stream, streamErr := c.Machines.Moving(moveCtx, &machinecontrolpb.MovingRequest{Machine: machineID}); streamErr == nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(doneCh)
			for {
				p, recvErr := stream.Recv()
				if recvErr != nil {
					return
				}
				if p == nil {
					continue
				}
				mu.Lock()
				progress = append(progress, p)
				mu.Unlock()
				if p.GetStep() == machinecontrolpb.MoveProgress_STEP_DONE ||
					p.GetStep() == machinecontrolpb.MoveProgress_STEP_FAILED {
					return
				}
			}
		}()
	} else {
		close(doneCh)
	}

	moveReq := &machinecontrolpb.MoveRequest{Machine: machineID}
	if targetNode != "" {
		to := targetNode
		moveReq.To = &to
	}
	if maxPause > 0 {
		ms := maxPause.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		moveReq.HeldStillAtMost = &ms
	}

	start := time.Now()
	placed, moveErr := c.Machines.Move(ctx, moveReq)
	total := time.Since(start)

	if moveErr == nil {
		// Allow a brief grace window for the final STEP_DONE frame to arrive.
		waitTimer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-doneCh:
		case <-waitTimer.C:
		case <-ctx.Done():
		}
		waitTimer.Stop()
	}

	cancelMove()
	wg.Wait()

	if moveErr != nil {
		var failWhy string
		mu.Lock()
		for _, p := range progress {
			if p.GetStep() == machinecontrolpb.MoveProgress_STEP_FAILED && p.GetWhy() != "" {
				failWhy = p.GetWhy()
			}
		}
		mu.Unlock()
		if failWhy != "" {
			return nil, fmt.Errorf("move machine %q to %q (%s): %w", machineID, targetNode, failWhy, moveErr)
		}
		return nil, fmt.Errorf("move machine %q to %q: %w", machineID, targetNode, moveErr)
	}
	if placed == nil {
		return nil, fmt.Errorf("move machine %q: server returned nil machine", machineID)
	}

	mu.Lock()
	captured := make([]*machinecontrolpb.MoveProgress, len(progress))
	copy(captured, progress)
	mu.Unlock()

	res := &LiveMoveResult{
		Placed:        placed,
		FromNode:      before.GetOn(),
		ToNode:        placed.GetOn(),
		TotalDuration: total,
		Progress:      captured,
	}
	for _, p := range captured {
		if p.Round != nil && p.GetRound()+1 > res.Rounds {
			res.Rounds = p.GetRound() + 1
		}
		if p.HeldStill != nil {
			res.PauseDuration = time.Duration(p.GetHeldStill()) * time.Millisecond
		}
	}
	return res, nil
}

// WatchOptions configures Client.WatchClusterEvents.
type WatchOptions struct {
	// After resumes streaming strictly after this Raft event index.
	After uint64
	// Machine optionally filters events to a single machine ID.
	Machine string
	// Node optionally filters events to a single node name.
	Node string
	// InitialBackoff sets the base upper bound for reconnect jitter backoff.
	InitialBackoff time.Duration
	// MaxBackoff caps the reconnect jitter backoff upper bound.
	MaxBackoff time.Duration
	// OnGap is invoked when an unfiltered stream observes an event index jump
	// greater than 1 (indicating missed/compacted events).
	OnGap func(expected, got uint64)
	// OnReconnect is invoked immediately before sleeping to reconnect after a
	// dropped stream.
	OnReconnect func(after uint64, attempt int, err error)
}

// WatchClusterEvents streams Cluster.Events with Follow=true and automatically
// reconnects with full-jitter backoff using a strictly monotonic Raft `at`
// cursor so duplicates are suppressed and interruptions resume cleanly.
//
// WatchClusterEvents stops and returns immediately if handler returns a non-nil
// error or when ctx is canceled/expired (returning WrapError(..., ctx.Err())).
func (c *Client) WatchClusterEvents(ctx context.Context, opts WatchOptions, handler func(*clustercontrolpb.Event) error) error {
	if c == nil || c.Cluster == nil {
		return fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if handler == nil {
		return fmt.Errorf("%w: event handler must not be nil", ErrInvalidArgument)
	}

	initDelay := opts.InitialBackoff
	if initDelay <= 0 {
		initDelay = defaultWatchInitDelay
	}
	maxDelay := opts.MaxBackoff
	if maxDelay <= 0 {
		maxDelay = defaultWatchMaxDelay
	}
	if maxDelay < initDelay {
		maxDelay = initDelay
	}

	unfiltered := opts.Machine == "" && opts.Node == ""
	lastAt := opts.After
	follow := true
	attempt := 0

	for {
		if err := ctx.Err(); err != nil {
			return WrapError("/virtax.control.cluster.Cluster/Events", err)
		}

		req := &clustercontrolpb.EventsRequest{Follow: &follow}
		if lastAt > 0 {
			after := lastAt
			req.After = &after
		}
		if opts.Machine != "" {
			m := opts.Machine
			req.Machine = &m
		}
		if opts.Node != "" {
			n := opts.Node
			req.Node = &n
		}

		stream, err := c.Cluster.Events(ctx, req)
		if err == nil {
			receivedAny := false
			for {
				ev, recvErr := stream.Recv()
				if recvErr != nil {
					err = recvErr
					break
				}
				if ev == nil {
					continue
				}
				at := ev.GetAt()
				if at <= lastAt && lastAt > 0 {
					continue
				}
				if unfiltered && opts.OnGap != nil && lastAt > 0 && at > lastAt+1 {
					opts.OnGap(lastAt+1, at)
				}
				if at > lastAt {
					lastAt = at
				}
				receivedAny = true
				attempt = 0

				if hErr := handler(ev); hErr != nil {
					return hErr
				}
			}
			if receivedAny && errors.Is(err, io.EOF) {
				err = ErrStreamClosed
			}
		}

		if ctx.Err() != nil {
			return WrapError("/virtax.control.cluster.Cluster/Events", ctx.Err())
		}

		attempt++
		if errors.Is(err, io.EOF) {
			err = ErrStreamClosed
		}
		if opts.OnReconnect != nil {
			opts.OnReconnect(lastAt, attempt, err)
		}

		var maxWait time.Duration
		if attempt > 62 {
			maxWait = maxDelay
		} else {
			scaled := float64(initDelay) * math.Pow(2, float64(attempt-1))
			maxWait = time.Duration(scaled)
			if scaled >= float64(maxDelay) || maxWait <= 0 {
				maxWait = maxDelay
			}
		}
		sleep := fullJitter(maxWait)
		c.logger.Debug("reconnecting virtax cluster event stream",
			slog.Uint64("after", lastAt),
			slog.Int("attempt", attempt),
			slog.Duration("backoff", sleep),
			slog.Any("error", err),
		)
		if sErr := sleepWithContext(ctx, sleep); sErr != nil {
			return WrapError("/virtax.control.cluster.Cluster/Events", sErr)
		}
	}
}

// ExecOptions configures Client.ExecInMachine.
type ExecOptions struct {
	Cwd     string
	Env     map[string]string
	User    string
	Stdin   []byte
	Timeout time.Duration
}

// ExecResult contains captured stdout, stderr, and termination status from
// Client.ExecInMachine.
type ExecResult struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int32
	Signal   string
}

// ExecStreamResult reports exit status from Client.ExecStream without
// buffering stdout or stderr in memory.
type ExecStreamResult struct {
	ExitCode int32
	Signal   string
}

// ExecStream runs cmd inside a running Virtax machine via Inside.Exec,
// streaming stdin from stdin directly to the gRPC stream and writing stdout and
// stderr chunks directly to stdout and stderr as they arrive.
func (c *Client) ExecStream(
	ctx context.Context,
	machineID string,
	cmd []string,
	opts ExecOptions,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
) (*ExecStreamResult, error) {
	if c == nil || c.Inside == nil {
		return nil, fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}
	if len(cmd) == 0 {
		return nil, fmt.Errorf("%w: command must not be empty", ErrInvalidArgument)
	}

	execCtx, cancel := context.WithCancel(ctx)
	if opts.Timeout > 0 {
		var timeoutCancel context.CancelFunc
		execCtx, timeoutCancel = context.WithTimeout(execCtx, opts.Timeout)
		defer timeoutCancel()
	}
	defer cancel()

	stream, err := c.Inside.Exec(execCtx)
	if err != nil {
		return nil, fmt.Errorf("open exec stream for %q: %w", machineID, err)
	}

	execSpec := &insidepb.Exec{
		Command: cmd,
		Env:     opts.Env,
	}
	if opts.Cwd != "" {
		cwd := opts.Cwd
		execSpec.Cwd = &cwd
	}
	if opts.User != "" {
		user := opts.User
		execSpec.User = &user
	}
	if opts.Timeout > 0 {
		sec := uint64(math.Ceil(opts.Timeout.Seconds()))
		if sec == 0 {
			sec = 1
		}
		execSpec.Timeout = &sec
	}

	if err := stream.Send(&insidepb.ExecRequest{
		Request: &insidepb.ExecRequest_Start{
			Start: &insidepb.ExecStart{
				Machine: machineID,
				Exec:    execSpec,
			},
		},
	}); err != nil {
		return nil, fmt.Errorf("send exec start for %q: %w", machineID, err)
	}

	var (
		sendErrC = make(chan error, 1)
		sendDone chan struct{}
	)
	if stdin == nil {
		_ = stream.CloseSend()
	} else {
		sendDone = make(chan struct{})
		go func() {
			defer close(sendDone)
			defer func() {
				_ = stream.CloseSend()
			}()
			buf := make([]byte, defaultStdinChunkSize)
			sentAny := false
			for {
				n, rErr := stdin.Read(buf)
				if n > 0 {
					sentAny = true
					chunk := make([]byte, n)
					copy(chunk, buf[:n])
					if sErr := stream.Send(&insidepb.ExecRequest{
						Request: &insidepb.ExecRequest_Typed{
							Typed: &insidepb.Typed{
								Typed: &insidepb.Typed_Bytes{Bytes: chunk},
							},
						},
					}); sErr != nil {
						sendErrC <- sErr
						return
					}
				}
				if errors.Is(rErr, io.EOF) {
					break
				}
				if rErr != nil {
					sendErrC <- rErr
					return
				}
			}
			if sentAny {
				if sErr := stream.Send(&insidepb.ExecRequest{
					Request: &insidepb.ExecRequest_Typed{
						Typed: &insidepb.Typed{
							Typed: &insidepb.Typed_End{End: true},
						},
					},
				}); sErr != nil {
					sendErrC <- sErr
					return
				}
			}
		}()
	}

	res := &ExecStreamResult{}
	var (
		exited  bool
		recvErr error
	)
	for {
		w, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			recvErr = err
			break
		}
		if w == nil {
			continue
		}
		switch payload := w.Written.(type) {
		case *insidepb.Written_Output:
			if stdout != nil && len(payload.Output) > 0 {
				if _, wErr := stdout.Write(payload.Output); wErr != nil {
					recvErr = wErr
					break
				}
			}
		case *insidepb.Written_Errors:
			if stderr != nil && len(payload.Errors) > 0 {
				if _, wErr := stderr.Write(payload.Errors); wErr != nil {
					recvErr = wErr
					break
				}
			}
		case *insidepb.Written_Exited:
			exited = true
			if payload.Exited != nil {
				switch ex := payload.Exited.Exited.(type) {
				case *insidepb.Exited_Code:
					res.ExitCode = ex.Code
				case *insidepb.Exited_Signal:
					res.Signal = ex.Signal
				}
			}
		}
		if recvErr != nil {
			break
		}
	}

	// Cancel the exec stream context so any blocked stream.Send unwinds promptly.
	cancel()
	if sendDone != nil && !exited {
		<-sendDone
	} else if sendDone != nil {
		// Wait briefly for non-blocking readers (e.g. bytes.Reader) without
		// deadlocking on interactive stdin pipes the caller has not closed yet.
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-sendDone:
		case <-t.C:
		}
		t.Stop()
	}

	if recvErr != nil {
		return nil, fmt.Errorf("exec in %q: %w", machineID, recvErr)
	}
	select {
	case sendErr := <-sendErrC:
		if !exited {
			return nil, fmt.Errorf("send stdin to %q: %w", machineID, sendErr)
		}
	default:
	}
	return res, nil
}

// ExecInMachine runs a command inside a running Virtax machine via ExecStream
// and buffers stdout and stderr for convenience callers.
func (c *Client) ExecInMachine(ctx context.Context, machineID string, cmd []string, opts ExecOptions) (*ExecResult, error) {
	var (
		stdin  io.Reader
		stdout bytes.Buffer
		stderr bytes.Buffer
	)
	if len(opts.Stdin) > 0 {
		stdin = bytes.NewReader(opts.Stdin)
	}
	sr, err := c.ExecStream(ctx, machineID, cmd, opts, stdin, &stdout, &stderr)
	if err != nil {
		return nil, err
	}
	return &ExecResult{
		Stdout:   stdout.Bytes(),
		Stderr:   stderr.Bytes(),
		ExitCode: sr.ExitCode,
		Signal:   sr.Signal,
	}, nil
}

// WriteFile streams data into path inside machineID via Virtax Fs.Write,
// sending WriteStart first followed by 32 KiB Chunk frames as required by
// control/api/proto/virtax/control/fs.proto.
func (c *Client) WriteFile(ctx context.Context, machineID, path string, data []byte, mode uint32, user string) (*fspb.Entry, error) {
	if c == nil || c.Fs == nil {
		return nil, fmt.Errorf("%w: Fs client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return nil, fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}
	if path == "" {
		return nil, fmt.Errorf("%w: path is required", ErrInvalidArgument)
	}

	stream, err := c.Fs.Write(ctx)
	if err != nil {
		return nil, fmt.Errorf("open Fs.Write stream for %q:%s: %w", machineID, path, err)
	}
	size := uint64(len(data))
	start := &fspb.WriteStart{
		Machine: machineID,
		Path:    []byte(path),
		Size:    &size,
	}
	if mode != 0 {
		m := mode
		start.Mode = &m
	}
	if user != "" {
		u := user
		start.User = &u
	}
	if err := stream.Send(&fspb.WriteRequest{
		Request: &fspb.WriteRequest_Start{Start: start},
	}); err != nil {
		return nil, fmt.Errorf("send Fs.Write start for %q:%s: %w", machineID, path, err)
	}
	for off := 0; off < len(data); off += defaultStdinChunkSize {
		end := off + defaultStdinChunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&fspb.WriteRequest{
			Request: &fspb.WriteRequest_Chunk{
				Chunk: &fspb.Chunk{Bytes: data[off:end]},
			},
		}); err != nil {
			return nil, fmt.Errorf("send Fs.Write chunk for %q:%s: %w", machineID, path, err)
		}
	}
	entry, err := stream.CloseAndRecv()
	if err != nil {
		return nil, fmt.Errorf("finalize Fs.Write for %q:%s: %w", machineID, path, err)
	}
	return entry, nil
}

// StreamLogsOptions configures Client.StreamLogs.
type StreamLogsOptions struct {
	Follow bool
	Tail   uint32
}

// StreamLogs streams stdout/stderr lines from a machine via Inside.Logs and
// invokes handler for each line until EOF, handler error, or context cancellation.
func (c *Client) StreamLogs(ctx context.Context, machineID string, opts StreamLogsOptions, handler func(*insidepb.Line) error) error {
	if c == nil || c.Inside == nil {
		return fmt.Errorf("%w: client not initialized", ErrInvalidArgument)
	}
	if machineID == "" {
		return fmt.Errorf("%w: machineID is required", ErrInvalidArgument)
	}
	if handler == nil {
		return fmt.Errorf("%w: log handler must not be nil", ErrInvalidArgument)
	}

	req := &insidepb.LogsRequest{
		Machine: machineID,
	}
	if opts.Follow {
		f := true
		req.Follow = &f
	}
	if opts.Tail > 0 {
		t := opts.Tail
		req.Tail = &t
	}

	stream, err := c.Inside.Logs(ctx, req)
	if err != nil {
		return fmt.Errorf("open logs stream for %q: %w", machineID, err)
	}
	for {
		line, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read logs for %q: %w", machineID, err)
		}
		if line == nil {
			continue
		}
		if hErr := handler(line); hErr != nil {
			return hErr
		}
	}
}

func buildDescribed(name string, labels map[string]string, tags []string) *machinepb.Described {
	if name == "" && len(labels) == 0 && len(tags) == 0 {
		return nil
	}
	d := &machinepb.Described{}
	if name != "" {
		n := name
		d.Name = &n
	}
	if len(labels) > 0 {
		cp := make(map[string]string, len(labels))
		for k, v := range labels {
			cp[k] = v
		}
		d.Labels = &machinepb.Labels{Labels: cp}
	}
	if len(tags) > 0 {
		cp := make([]string, len(tags))
		copy(cp, tags)
		d.Tags = &machinepb.Tags{Tags: cp}
	}
	return d
}
