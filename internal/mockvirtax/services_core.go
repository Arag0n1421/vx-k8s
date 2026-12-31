package mockvirtax

import (
	"context"
	"sort"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type machineService struct {
	machinecontrolpb.UnimplementedMachineServer
	s *Server
}

func (m *machineService) Create(ctx context.Context, req *machinecontrolpb.CreateRequest) (*clusterpb.Placed, error) {
	if req == nil || req.GetStart() == nil || req.GetStart().GetFrom() == nil {
		return nil, status.Error(codes.InvalidArgument, "start source is required")
	}

	var (
		latency   = m.s.cfg.profile.ColdBootOCI
		isFromPt  bool
		sourcePt  string
		depth     int
		shape     = &machinepb.Shape{Cpus: 2, Memory: 1 << 30, Most: &machinepb.Most{Cpus: 2, Memory: 1 << 30}, Kind: machinepb.Kind_KIND_OCI}
		inside    = &machinepb.Inside{}
		blockName = "root"
		diskID    string
	)

	m.s.mu.RLock()
	switch src := req.GetStart().GetFrom().(type) {
	case *machinepb.Start_Oci:
		if src.Oci == nil || src.Oci.GetDisk() == "" {
			m.s.mu.RUnlock()
			return nil, status.Error(codes.InvalidArgument, "oci start requires disk")
		}
		d, ok := m.s.disks[src.Oci.GetDisk()]
		if !ok {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.NotFound, "no such disk %q", src.Oci.GetDisk())
		}
		if d.GetFrozen() {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.FailedPrecondition, "disk %q is frozen", d.GetId())
		}
		diskID = d.GetId()
		if sz := src.Oci.GetSize(); sz != nil {
			if sz.GetCpus() > 0 {
				shape.Cpus = sz.GetCpus()
				shape.Most.Cpus = sz.GetCpus()
			}
			if sz.GetMemory() > 0 {
				shape.Memory = sz.GetMemory()
				shape.Most.Memory = sz.GetMemory()
			}
			if sz.GetMost() != nil {
				if sz.GetMost().Cpus != nil {
					shape.Most.Cpus = sz.GetMost().GetCpus()
				}
				if sz.GetMost().Memory != nil {
					shape.Most.Memory = sz.GetMost().GetMemory()
				}
			}
		}
		if src.Oci.GetInside() != nil {
			inside = proto.Clone(src.Oci.GetInside()).(*machinepb.Inside)
		}
	case *machinepb.Start_Efi:
		if src.Efi == nil || src.Efi.GetDisk() == "" {
			m.s.mu.RUnlock()
			return nil, status.Error(codes.InvalidArgument, "efi start requires disk")
		}
		if _, ok := m.s.disks[src.Efi.GetDisk()]; !ok {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.NotFound, "no such disk %q", src.Efi.GetDisk())
		}
		diskID = src.Efi.GetDisk()
		shape.Kind = machinepb.Kind_KIND_EFI
		if sz := src.Efi.GetSize(); sz != nil {
			if sz.GetCpus() > 0 {
				shape.Cpus = sz.GetCpus()
				shape.Most.Cpus = sz.GetCpus()
			}
			if sz.GetMemory() > 0 {
				shape.Memory = sz.GetMemory()
				shape.Most.Memory = sz.GetMemory()
			}
		}
	case *machinepb.Start_Point:
		isFromPt = true
		latency = m.s.cfg.profile.StartFromPoint
		if src.Point == nil || src.Point.GetPoint() == "" || src.Point.GetDisk() == "" {
			m.s.mu.RUnlock()
			return nil, status.Error(codes.InvalidArgument, "point start requires point and disk")
		}
		sourcePt = src.Point.GetPoint()
		pt, ok := m.s.points[sourcePt]
		if !ok {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.NotFound, "no such point %q", sourcePt)
		}
		if !pt.GetReady() {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.FailedPrecondition, "point %q is not ready", sourcePt)
		}
		d, ok := m.s.disks[src.Point.GetDisk()]
		if !ok {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.NotFound, "no such disk %q", src.Point.GetDisk())
		}
		if d.GetFrozen() {
			m.s.mu.RUnlock()
			return nil, status.Errorf(codes.FailedPrecondition, "disk %q is frozen", d.GetId())
		}
		diskID = d.GetId()
		depth = m.s.pointDepth[sourcePt]
		if pt.GetShape() != nil {
			shape = proto.Clone(pt.GetShape()).(*machinepb.Shape)
			shape.Devices = nil // caller attaches new devices for fork
		}
		if pt.GetInside() != nil {
			inside = proto.Clone(pt.GetInside()).(*machinepb.Inside)
		}
	}
	m.s.mu.RUnlock()

	if err := sleepCtx(ctx, latency); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	m.s.mu.Lock()
	defer m.s.mu.Unlock()

	worker, err := m.s.pickWorkerLocked(req.GetOn(), "")
	if err != nil {
		return nil, err
	}

	// Build attached devices, assigning IPv4 addresses to any NetDevice lacking one.
	devices := make([]*machinepb.Device, 0, len(req.GetDevices())+1)
	devices = append(devices, &machinepb.Device{
		Kind: &machinepb.Device_Block{
			Block: &machinepb.BlockDevice{Name: blockName, Disk: diskID},
		},
	})
	for _, dev := range req.GetDevices() {
		if dev == nil {
			continue
		}
		cp := proto.Clone(dev).(*machinepb.Device)
		if netDev := cp.GetNet(); netDev != nil {
			if _, ok := m.s.networks[netDev.GetNetwork()]; !ok && netDev.GetNetwork() != "" {
				return nil, status.Errorf(codes.NotFound, "no such network %q", netDev.GetNetwork())
			}
			if rules := netDev.GetEgress().GetRules().GetRules(); len(rules) > 32 {
				return nil, status.Errorf(codes.InvalidArgument, "egress rules count %d exceeds MOST_RULES limit 32", len(rules))
			}
			if netDev.Address == nil || *netDev.Address == "" {
				addr := m.s.allocIPLocked()
				netDev.Address = &addr
			}
		}
		devices = append(devices, cp)
	}
	shape.Devices = devices

	id := newID("mch")
	phase := machinepb.Phase_PHASE_STOPPED
	wanted := machinepb.Phase_PHASE_STOPPED
	if isFromPt {
		phase = machinepb.Phase_PHASE_RUNNING
		wanted = machinepb.Phase_PHASE_RUNNING
	}

	placed := &clusterpb.Placed{
		Id:     id,
		Shape:  shape,
		Inside: inside,
		On:     &worker,
		Phase:  phase,
		Wanted: wanted,
		Made:   timestamppb.Now(),
	}
	if isFromPt {
		placed.From = &sourcePt
	}
	applyDescribed(&placed.Name, &placed.Labels, &placed.Tags, req.GetDescribed())

	m.s.machines[id] = placed
	m.s.machineDepth[id] = depth
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachineCreated{
			MachineCreated: &clustercontrolpb.MachineCreated{Machine: id},
		},
	})
	if isFromPt {
		m.s.emitEventLocked(&clustercontrolpb.Event{
			What: &clustercontrolpb.Event_MachinePhase{
				MachinePhase: &clustercontrolpb.MachinePhase{
					Machine: id,
					From:    machinepb.Phase_PHASE_STOPPED,
					To:      machinepb.Phase_PHASE_RUNNING,
				},
			},
		})
	}
	return proto.Clone(placed).(*clusterpb.Placed), nil
}

func (m *machineService) Get(_ context.Context, req *machinecontrolpb.GetRequest) (*clusterpb.Placed, error) {
	m.s.mu.RLock()
	defer m.s.mu.RUnlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) List(_ context.Context, req *machinecontrolpb.ListRequest) (*machinecontrolpb.ListAnswer, error) {
	m.s.mu.RLock()
	defer m.s.mu.RUnlock()
	var out []*clusterpb.Placed
	for _, mc := range m.s.machines {
		if req.On != nil && mc.GetOn() != *req.On {
			continue
		}
		if req.Phase != nil && mc.GetPhase() != *req.Phase {
			continue
		}
		if req.Kind != nil && mc.GetShape().GetKind() != *req.Kind {
			continue
		}
		if req.Network != nil {
			matched := false
			for _, dev := range mc.GetShape().GetDevices() {
				if dev.GetNet() != nil && dev.GetNet().GetNetwork() == *req.Network {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if req.Disk != nil {
			matched := false
			for _, dev := range mc.GetShape().GetDevices() {
				if dev.GetBlock() != nil && dev.GetBlock().GetDisk() == *req.Disk {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if !matchesFilter(mc.GetName(), mc.GetLabels(), mc.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(mc).(*clusterpb.Placed))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &machinecontrolpb.ListAnswer{Machines: out}, nil
}

func (m *machineService) Update(_ context.Context, req *machinecontrolpb.UpdateRequest) (*clusterpb.Placed, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	applyDescribed(&mc.Name, &mc.Labels, &mc.Tags, req.GetDescribed())
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_Changed{
			Changed: &clustercontrolpb.Changed{Of: clustercontrolpb.Changed_OF_MACHINE, Id: mc.GetId()},
		},
	})
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) Remove(_ context.Context, req *machinecontrolpb.RemoveRequest) (*machinecontrolpb.RemoveAnswer, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	id := normalizeID(req.GetMachine())
	mc, ok := m.s.machines[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	var left []string
	for _, dev := range mc.GetShape().GetDevices() {
		if blk := dev.GetBlock(); blk != nil && blk.GetDisk() != "" {
			left = append(left, blk.GetDisk())
		}
	}
	delete(m.s.machines, id)
	delete(m.s.machineDepth, id)
	delete(m.s.machineLogs, id)
	delete(m.s.machineFiles, id)
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachineRemoved{
			MachineRemoved: &clustercontrolpb.MachineRemoved{Machine: id},
		},
	})
	return &machinecontrolpb.RemoveAnswer{Removed: id, Left: left}, nil
}

func (m *machineService) Start(ctx context.Context, req *machinecontrolpb.StartRequest) (*clusterpb.Wanted, error) {
	if err := sleepCtx(ctx, m.s.cfg.profile.ColdBootOCI); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return m.transition(req.GetMachine(), []machinepb.Phase{machinepb.Phase_PHASE_STOPPED}, machinepb.Phase_PHASE_RUNNING)
}

func (m *machineService) Stop(_ context.Context, req *machinecontrolpb.StopRequest) (*clusterpb.Wanted, error) {
	return m.transition(req.GetMachine(), []machinepb.Phase{
		machinepb.Phase_PHASE_RUNNING,
		machinepb.Phase_PHASE_PAUSED,
		machinepb.Phase_PHASE_HIBERNATED,
	}, machinepb.Phase_PHASE_STOPPED)
}

func (m *machineService) Pause(_ context.Context, req *machinecontrolpb.PauseRequest) (*clusterpb.Wanted, error) {
	return m.transition(req.GetMachine(), []machinepb.Phase{machinepb.Phase_PHASE_RUNNING}, machinepb.Phase_PHASE_PAUSED)
}

func (m *machineService) Resume(_ context.Context, req *machinecontrolpb.ResumeRequest) (*clusterpb.Wanted, error) {
	return m.transition(req.GetMachine(), []machinepb.Phase{machinepb.Phase_PHASE_PAUSED}, machinepb.Phase_PHASE_RUNNING)
}

func (m *machineService) Hibernate(ctx context.Context, req *machinecontrolpb.HibernateRequest) (*clusterpb.Wanted, error) {
	if err := sleepCtx(ctx, m.s.cfg.profile.Hibernate); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return m.transition(req.GetMachine(), []machinepb.Phase{machinepb.Phase_PHASE_RUNNING}, machinepb.Phase_PHASE_HIBERNATED)
}

func (m *machineService) Wake(ctx context.Context, req *machinecontrolpb.WakeRequest) (*clusterpb.Wanted, error) {
	m.s.mu.RLock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	var delay = m.s.cfg.profile.WakeUnpinned
	if ok && mc.GetFrom() != "" {
		if pt, okPt := m.s.points[mc.GetFrom()]; okPt && isPointPinnedOn(pt, mc.GetOn()) {
			delay = m.s.cfg.profile.WakePinned
		}
	}
	m.s.mu.RUnlock()

	if err := sleepCtx(ctx, delay); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return m.transition(req.GetMachine(), []machinepb.Phase{machinepb.Phase_PHASE_HIBERNATED}, machinepb.Phase_PHASE_RUNNING)
}

func (m *machineService) transition(id string, allowedFrom []machinepb.Phase, to machinepb.Phase) (*clusterpb.Wanted, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	id = normalizeID(id)
	mc, ok := m.s.machines[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	from := mc.GetPhase()
	valid := false
	for _, p := range allowedFrom {
		if from == p {
			valid = true
			break
		}
	}
	if !valid {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot transition machine %q from %s to %s", id, from, to)
	}
	mc.Phase = to
	mc.Wanted = to
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachinePhase{
			MachinePhase: &clustercontrolpb.MachinePhase{
				Machine: id,
				From:    from,
				To:      to,
			},
		},
	})
	return &clusterpb.Wanted{Machine: id, Wanted: to}, nil
}

func (m *machineService) Capture(ctx context.Context, req *machinecontrolpb.CaptureRequest) (*machinepb.Point, error) {
	// Simulate guest service before-capture hook delay/timeout.
	if delay := m.s.Faults.captureDelay(); delay > 0 {
		wait := delay
		limit := m.s.cfg.beforeCaptureLimit
		timedOut := delay > limit
		if timedOut {
			wait = limit
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		if timedOut {
			return nil, status.Errorf(codes.DeadlineExceeded, "before-capture hook timed out after %s", limit)
		}
	}

	if err := sleepCtx(ctx, m.s.cfg.profile.Capture); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	id := normalizeID(req.GetMachine())
	mc, ok := m.s.machines[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	if mc.GetPhase() != machinepb.Phase_PHASE_RUNNING && mc.GetPhase() != machinepb.Phase_PHASE_PAUSED {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot capture machine %q in phase %s", id, mc.GetPhase())
	}

	nextDepth := m.s.machineDepth[id] + 1
	if nextDepth > m.s.cfg.maxLayerDepth {
		return nil, status.Errorf(
			codes.FailedPrecondition,
			"copy-on-write layer depth %d exceeds maximum %d for machine %q",
			nextDepth, m.s.cfg.maxLayerDepth, id,
		)
	}

	ptID := newID("pnt")
	var pointDisks []*machinepb.PointDisk
	for _, dev := range mc.GetShape().GetDevices() {
		if blk := dev.GetBlock(); blk != nil {
			pointDisks = append(pointDisks, &machinepb.PointDisk{
				Name: blk.GetName(),
				Disk: blk.GetDisk(),
			})
			if d, ok := m.s.disks[blk.GetDisk()]; ok {
				d.Frozen = true
			}
		}
	}

	pt := &machinepb.Point{
		Id:     ptID,
		Of:     id,
		Shape:  proto.Clone(mc.GetShape()).(*machinepb.Shape),
		Disks:  pointDisks,
		Ready:  true,
		Made:   timestamppb.Now(),
		Inside: proto.Clone(mc.GetInside()).(*machinepb.Inside),
		Needs:  proto.Clone(mc.GetNeeds()).(*machinepb.Needs),
	}
	applyDescribed(&pt.Name, &pt.Labels, &pt.Tags, req.GetDescribed())

	m.s.points[ptID] = pt
	m.s.pointDepth[ptID] = nextDepth
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_PointCaptured{
			PointCaptured: &clustercontrolpb.PointCaptured{Point: ptID, Of: id},
		},
	})
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_PointReady{
			PointReady: &clustercontrolpb.PointReady{Point: ptID, Of: id},
		},
	})
	return proto.Clone(pt).(*machinepb.Point), nil
}

func (m *machineService) Move(ctx context.Context, req *machinecontrolpb.MoveRequest) (*clusterpb.Placed, error) {
	id := normalizeID(req.GetMachine())
	m.s.mu.RLock()
	mc, ok := m.s.machines[id]
	if !ok {
		m.s.mu.RUnlock()
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	from := mc.GetOn()
	phase := mc.GetPhase()
	m.s.mu.RUnlock()

	if phase != machinepb.Phase_PHASE_RUNNING && phase != machinepb.Phase_PHASE_PAUSED {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot move machine %q in phase %s", id, phase)
	}

	if req.GetTo() != "" && req.GetTo() == from {
		return nil, status.Errorf(codes.FailedPrecondition, "machine %q is already on worker %q", id, from)
	}

	m.s.mu.RLock()
	to, err := m.s.pickWorkerLocked(req.GetTo(), from)
	m.s.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	m.s.publishMoveProgress(id, &machinecontrolpb.MoveProgress{
		Machine: id, From: from, To: to,
		Step: machinecontrolpb.MoveProgress_STEP_PREPARING,
	})

	totalDelay := m.s.cfg.profile.LiveMoveTotal
	pauseDelay := m.s.cfg.profile.LiveMovePause
	if err := sleepCtx(ctx, totalDelay/2); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	r0 := uint32(0)
	rem0 := uint64(64) << 20
	m.s.publishMoveProgress(id, &machinecontrolpb.MoveProgress{
		Machine: id, From: from, To: to,
		Step:      machinecontrolpb.MoveProgress_STEP_COPYING_MEMORY,
		Round:     &r0,
		Remaining: &rem0,
	})

	r1 := uint32(1)
	rem1 := uint64(4) << 20
	m.s.publishMoveProgress(id, &machinecontrolpb.MoveProgress{
		Machine: id, From: from, To: to,
		Step:      machinecontrolpb.MoveProgress_STEP_COPYING_MEMORY,
		Round:     &r1,
		Remaining: &rem1,
	})

	if err := sleepCtx(ctx, totalDelay/2); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	m.s.publishMoveProgress(id, &machinecontrolpb.MoveProgress{
		Machine: id, From: from, To: to,
		Step: machinecontrolpb.MoveProgress_STEP_SWITCHING_OVER,
	})

	heldMs := uint64(pauseDelay.Milliseconds())
	if pauseDelay == 0 {
		heldMs = 0
	} else if heldMs == 0 {
		heldMs = 1
	}

	m.s.mu.Lock()
	mc, ok = m.s.machines[id]
	if !ok {
		m.s.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	mc.On = &to
	mc.Moving = nil
	m.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachineMoved{
			MachineMoved: &clustercontrolpb.MachineMoved{Machine: id, From: from, To: to},
		},
	})
	cloned := proto.Clone(mc).(*clusterpb.Placed)
	m.s.mu.Unlock()

	m.s.publishMoveProgress(id, &machinecontrolpb.MoveProgress{
		Machine:   id,
		From:      from,
		To:        to,
		Step:      machinecontrolpb.MoveProgress_STEP_DONE,
		Round:     &r1,
		HeldStill: &heldMs,
	})
	return cloned, nil
}

func (m *machineService) Back(_ context.Context, req *machinecontrolpb.BackRequest) (*clusterpb.Placed, error) {
	m.s.mu.RLock()
	defer m.s.mu.RUnlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	if mc.GetArriving() == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "machine %q is not arriving from a move", mc.GetId())
	}
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) Resize(_ context.Context, req *machinecontrolpb.ResizeRequest) (*clusterpb.Placed, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	if req.Cpus != nil {
		mc.Shape.Cpus = *req.Cpus
		if mc.Shape.Most.Cpus < *req.Cpus {
			mc.Shape.Most.Cpus = *req.Cpus
		}
	}
	if req.Memory != nil {
		mc.Shape.Memory = *req.Memory
		if mc.Shape.Most.Memory < *req.Memory {
			mc.Shape.Most.Memory = *req.Memory
		}
	}
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) Plug(_ context.Context, req *machinecontrolpb.PlugRequest) (*clusterpb.Placed, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	dev := proto.Clone(req.GetDevice()).(*machinepb.Device)
	if netDev := dev.GetNet(); netDev != nil && (netDev.Address == nil || *netDev.Address == "") {
		addr := m.s.allocIPLocked()
		netDev.Address = &addr
	}
	mc.Shape.Devices = append(mc.Shape.Devices, dev)
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) Unplug(_ context.Context, req *machinecontrolpb.UnplugRequest) (*clusterpb.Placed, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	name := req.GetName()
	kept := mc.Shape.Devices[:0]
	found := false
	for _, dev := range mc.Shape.Devices {
		devName := ""
		if b := dev.GetBlock(); b != nil {
			devName = b.GetName()
		} else if n := dev.GetNet(); n != nil {
			devName = n.GetName()
		}
		if devName == name {
			found = true
			continue
		}
		kept = append(kept, dev)
	}
	if !found {
		return nil, status.Errorf(codes.NotFound, "no such device %q on machine %q", name, mc.GetId())
	}
	mc.Shape.Devices = kept
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (m *machineService) Egress(_ context.Context, req *machinecontrolpb.EgressRequest) (*clusterpb.Placed, error) {
	if rules := req.GetEgress().GetRules().GetRules(); len(rules) > 32 {
		return nil, status.Errorf(codes.InvalidArgument, "egress rules count %d exceeds MOST_RULES limit 32", len(rules))
	}
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	for _, dev := range mc.GetShape().GetDevices() {
		if n := dev.GetNet(); n != nil && n.GetName() == req.GetNet() {
			n.Egress = proto.Clone(req.GetEgress()).(*machinepb.Egress)
			return proto.Clone(mc).(*clusterpb.Placed), nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "no such net device %q on machine %q", req.GetNet(), mc.GetId())
}

func (m *machineService) Names(_ context.Context, req *machinecontrolpb.NamesRequest) (*clusterpb.Placed, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	mc, ok := m.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	for _, dev := range mc.GetShape().GetDevices() {
		if n := dev.GetNet(); n != nil && n.GetName() == req.GetNet() {
			cp := make([]string, len(req.GetNames()))
			copy(cp, req.GetNames())
			n.Names = cp
			return proto.Clone(mc).(*clusterpb.Placed), nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "no such net device %q on machine %q", req.GetNet(), mc.GetId())
}

func (m *machineService) Moving(req *machinecontrolpb.MovingRequest, stream machinecontrolpb.Machine_MovingServer) error {
	id := normalizeID(req.GetMachine())
	m.s.mu.Lock()
	if _, ok := m.s.machines[id]; !ok {
		m.s.mu.Unlock()
		return status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	sub := &moveSub{ch: make(chan *machinecontrolpb.MoveProgress, 32)}
	if m.s.moveSubs[id] == nil {
		m.s.moveSubs[id] = make(map[*moveSub]struct{})
	}
	m.s.moveSubs[id][sub] = struct{}{}
	m.s.mu.Unlock()

	defer func() {
		m.s.mu.Lock()
		delete(m.s.moveSubs[id], sub)
		if len(m.s.moveSubs[id]) == 0 {
			delete(m.s.moveSubs, id)
		}
		m.s.mu.Unlock()
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case p, ok := <-sub.ch:
			if !ok {
				return nil
			}
			if err := stream.Send(p); err != nil {
				return err
			}
			if p.GetStep() == machinecontrolpb.MoveProgress_STEP_DONE ||
				p.GetStep() == machinecontrolpb.MoveProgress_STEP_FAILED {
				return nil
			}
		}
	}
}

type diskService struct {
	diskpb.UnimplementedDiskServer
	s *Server
}

func (d *diskService) Create(_ context.Context, req *diskpb.CreateRequest) (*machinepb.Disk, error) {
	if req.GetSize() == 0 {
		return nil, status.Error(codes.InvalidArgument, "disk size must be > 0")
	}
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return d.createLocked(req.GetSize(), nil, req.GetDescribed(), 0), nil
}

func (d *diskService) FromImage(_ context.Context, req *diskpb.FromImageRequest) (*machinepb.Disk, error) {
	if req.GetImage() == "" {
		return nil, status.Error(codes.InvalidArgument, "image is required")
	}
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	says := &machinepb.ImageSays{Image: req.GetImage()}
	dk := d.createLocked(uint64(10)<<30, says, req.GetDescribed(), 0)
	if req.Architecture != nil {
		arch := *req.Architecture
		dk.Architecture = &arch
	}
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) FromUrl(_ context.Context, req *diskpb.FromUrlRequest) (*machinepb.Disk, error) {
	if req.GetUrl() == "" {
		return nil, status.Error(codes.InvalidArgument, "url is required")
	}
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return d.createLocked(uint64(10)<<30, nil, req.GetDescribed(), 0), nil
}

func (d *diskService) Copy(ctx context.Context, req *diskpb.CopyRequest) (*machinepb.Disk, error) {
	if err := sleepCtx(ctx, d.s.cfg.profile.DiskCopy); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	src, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	nextDepth := d.s.diskDepth[src.GetId()] + 1
	dk := d.createLocked(src.GetSize(), src.GetSays(), req.GetDescribed(), nextDepth)
	if src.Architecture != nil {
		arch := *src.Architecture
		dk.Architecture = &arch
	}
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) createLocked(size uint64, says *machinepb.ImageSays, desc *machinepb.Described, depth int) *machinepb.Disk {
	id := newID("dsk")
	var clonedSays *machinepb.ImageSays
	if says != nil {
		clonedSays = proto.Clone(says).(*machinepb.ImageSays)
	}
	dk := &machinepb.Disk{
		Id:    id,
		Size:  size,
		Ready: true,
		Says:  clonedSays,
		Made:  timestamppb.Now(),
	}
	applyDescribed(&dk.Name, &dk.Labels, &dk.Tags, desc)
	d.s.disks[id] = dk
	d.s.diskDepth[id] = depth
	d.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_DiskCreated{
			DiskCreated: &clustercontrolpb.DiskCreated{Disk: id},
		},
	})
	d.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_DiskReady{
			DiskReady: &clustercontrolpb.DiskReady{Disk: id},
		},
	})
	return proto.Clone(dk).(*machinepb.Disk)
}

func (d *diskService) Grow(_ context.Context, req *diskpb.GrowRequest) (*machinepb.Disk, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	dk, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	if req.GetSize() < dk.GetSize() {
		return nil, status.Errorf(codes.InvalidArgument, "cannot shrink disk %q from %d to %d", dk.GetId(), dk.GetSize(), req.GetSize())
	}
	dk.Size = req.GetSize()
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) Get(_ context.Context, req *diskpb.GetRequest) (*machinepb.Disk, error) {
	d.s.mu.RLock()
	defer d.s.mu.RUnlock()
	dk, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) List(_ context.Context, req *diskpb.ListRequest) (*diskpb.ListAnswer, error) {
	d.s.mu.RLock()
	defer d.s.mu.RUnlock()
	var out []*machinepb.Disk
	for _, dk := range d.s.disks {
		if req.Frozen != nil && dk.GetFrozen() != *req.Frozen {
			continue
		}
		if !matchesFilter(dk.GetName(), dk.GetLabels(), dk.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(dk).(*machinepb.Disk))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &diskpb.ListAnswer{Disks: out}, nil
}

func (d *diskService) Update(_ context.Context, req *diskpb.UpdateRequest) (*machinepb.Disk, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	dk, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	applyDescribed(&dk.Name, &dk.Labels, &dk.Tags, req.GetDescribed())
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) Ready(ctx context.Context, req *diskpb.ReadyRequest) (*machinepb.Disk, error) {
	return d.Get(ctx, &diskpb.GetRequest{Disk: req.GetDisk()})
}

func (d *diskService) Remove(_ context.Context, req *diskpb.RemoveRequest) (*diskpb.RemoveAnswer, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	id := normalizeID(req.GetDisk())
	dk, ok := d.s.disks[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", id)
	}
	if dk.GetFrozen() {
		st, stErr := status.Newf(codes.FailedPrecondition, "disk %q is frozen", id).WithDetails(&machinepb.DiskFrozen{Disk: id})
		if stErr == nil {
			return nil, st.Err()
		}
		return nil, status.Errorf(codes.FailedPrecondition, "disk %q is frozen", id)
	}
	for mID, mc := range d.s.machines {
		for _, dev := range mc.GetShape().GetDevices() {
			if b := dev.GetBlock(); b != nil && b.GetDisk() == id {
				st, stErr := status.Newf(codes.FailedPrecondition, "disk %q is in use by machine %q", id, mID).WithDetails(&machinepb.DiskInUse{Disk: id, Machine: mID})
				if stErr == nil {
					return nil, st.Err()
				}
				return nil, status.Errorf(codes.FailedPrecondition, "disk %q is in use by machine %q", id, mID)
			}
		}
	}
	delete(d.s.disks, id)
	delete(d.s.diskDepth, id)
	d.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_DiskRemoved{
			DiskRemoved: &clustercontrolpb.DiskRemoved{Disk: id},
		},
	})
	return &diskpb.RemoveAnswer{Removed: id}, nil
}

func (d *diskService) Pin(_ context.Context, req *diskpb.PinRequest) (*machinepb.Disk, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	dk, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	pinned, err := d.s.buildPinnedLocked(req.GetOn())
	if err != nil {
		return nil, err
	}
	dk.Pinned = pinned
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (d *diskService) Unpin(_ context.Context, req *diskpb.UnpinRequest) (*machinepb.Disk, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	dk, ok := d.s.disks[normalizeID(req.GetDisk())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such disk %q", req.GetDisk())
	}
	dk.Pinned = nil
	return proto.Clone(dk).(*machinepb.Disk), nil
}

func (s *Server) buildPinnedLocked(requested []string) (*machinepb.Pinned, error) {
	var targets []string
	if len(requested) > 0 {
		for _, w := range requested {
			if _, ok := s.members[w]; !ok {
				return nil, status.Errorf(codes.NotFound, "no such worker %q", w)
			}
			targets = append(targets, w)
		}
	} else {
		for name, m := range s.members {
			if m.GetNode().GetWorker() != nil {
				targets = append(targets, name)
			}
		}
		sort.Strings(targets)
	}
	p := &machinepb.Pinned{
		On:      targets,
		Workers: uint32(len(targets)),
	}
	if len(requested) > 0 {
		p.To = append([]string(nil), requested...)
	}
	return p, nil
}

type pointService struct {
	pointpb.UnimplementedPointServer
	s *Server
}

func (p *pointService) Get(_ context.Context, req *pointpb.GetRequest) (*machinepb.Point, error) {
	p.s.mu.RLock()
	defer p.s.mu.RUnlock()
	pt, ok := p.s.points[normalizeID(req.GetPoint())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such point %q", req.GetPoint())
	}
	return proto.Clone(pt).(*machinepb.Point), nil
}

func (p *pointService) List(_ context.Context, req *pointpb.ListRequest) (*pointpb.ListAnswer, error) {
	p.s.mu.RLock()
	defer p.s.mu.RUnlock()
	var out []*machinepb.Point
	for _, pt := range p.s.points {
		if req.Of != nil && pt.GetOf() != *req.Of {
			continue
		}
		if !matchesFilter(pt.GetName(), pt.GetLabels(), pt.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(pt).(*machinepb.Point))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &pointpb.ListAnswer{Points: out}, nil
}

func (p *pointService) Update(_ context.Context, req *pointpb.UpdateRequest) (*machinepb.Point, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	pt, ok := p.s.points[normalizeID(req.GetPoint())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such point %q", req.GetPoint())
	}
	applyDescribed(&pt.Name, &pt.Labels, &pt.Tags, req.GetDescribed())
	return proto.Clone(pt).(*machinepb.Point), nil
}

func (p *pointService) Ready(ctx context.Context, req *pointpb.ReadyRequest) (*machinepb.Point, error) {
	return p.Get(ctx, &pointpb.GetRequest{Point: req.GetPoint()})
}

func (p *pointService) Remove(_ context.Context, req *pointpb.RemoveRequest) (*pointpb.RemoveAnswer, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	id := normalizeID(req.GetPoint())
	pt, ok := p.s.points[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such point %q", id)
	}
	of := pt.GetOf()
	delete(p.s.points, id)
	delete(p.s.pointDepth, id)
	p.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_PointRemoved{
			PointRemoved: &clustercontrolpb.PointRemoved{Point: id, Of: of},
		},
	})
	return &pointpb.RemoveAnswer{Removed: id}, nil
}

func (p *pointService) Pin(_ context.Context, req *pointpb.PinRequest) (*machinepb.Point, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	pt, ok := p.s.points[normalizeID(req.GetPoint())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such point %q", req.GetPoint())
	}
	pinned, err := p.s.buildPinnedLocked(req.GetOn())
	if err != nil {
		return nil, err
	}
	pt.Pinned = pinned
	return proto.Clone(pt).(*machinepb.Point), nil
}

func (p *pointService) Unpin(_ context.Context, req *pointpb.UnpinRequest) (*machinepb.Point, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	pt, ok := p.s.points[normalizeID(req.GetPoint())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such point %q", req.GetPoint())
	}
	pt.Pinned = nil
	return proto.Clone(pt).(*machinepb.Point), nil
}

type networkService struct {
	networkpb.UnimplementedNetworkServer
	s *Server
}

func (n *networkService) Create(_ context.Context, req *networkpb.CreateRequest) (*machinepb.Network, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	id := newID("net")
	nw := &machinepb.Network{
		Id:    id,
		Made:  timestamppb.Now(),
		Range: req.Range,
	}
	applyDescribed(&nw.Name, &nw.Labels, &nw.Tags, req.GetDescribed())
	n.s.networks[id] = nw
	n.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NetworkCreated{
			NetworkCreated: &clustercontrolpb.NetworkCreated{Network: id},
		},
	})
	return proto.Clone(nw).(*machinepb.Network), nil
}

func (n *networkService) Get(_ context.Context, req *networkpb.GetRequest) (*machinepb.Network, error) {
	n.s.mu.RLock()
	defer n.s.mu.RUnlock()
	nw, ok := n.s.networks[normalizeID(req.GetNetwork())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such network %q", req.GetNetwork())
	}
	return proto.Clone(nw).(*machinepb.Network), nil
}

func (n *networkService) List(_ context.Context, req *networkpb.ListRequest) (*networkpb.ListAnswer, error) {
	n.s.mu.RLock()
	defer n.s.mu.RUnlock()
	var out []*machinepb.Network
	for _, nw := range n.s.networks {
		if !matchesFilter(nw.GetName(), nw.GetLabels(), nw.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(nw).(*machinepb.Network))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &networkpb.ListAnswer{Networks: out}, nil
}

func (n *networkService) Update(_ context.Context, req *networkpb.UpdateRequest) (*machinepb.Network, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	nw, ok := n.s.networks[normalizeID(req.GetNetwork())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such network %q", req.GetNetwork())
	}
	applyDescribed(&nw.Name, &nw.Labels, &nw.Tags, req.GetDescribed())
	return proto.Clone(nw).(*machinepb.Network), nil
}

func (n *networkService) Remove(_ context.Context, req *networkpb.RemoveRequest) (*networkpb.RemoveAnswer, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	id := normalizeID(req.GetNetwork())
	if _, ok := n.s.networks[id]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such network %q", id)
	}
	delete(n.s.networks, id)
	n.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NetworkRemoved{
			NetworkRemoved: &clustercontrolpb.NetworkRemoved{Network: id},
		},
	})
	return &networkpb.RemoveAnswer{Removed: id}, nil
}

type clusterService struct {
	clustercontrolpb.UnimplementedClusterServer
	s *Server
}

func (c *clusterService) Join(_ context.Context, req *clustercontrolpb.JoinRequest) (*clusterpb.Member, error) {
	if req.GetNode() == nil {
		return nil, status.Error(codes.InvalidArgument, "node is required")
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	var name string
	if w := req.GetNode().GetWorker(); w != nil {
		name = w.GetName()
	} else if ing := req.GetNode().GetIngress(); ing != nil {
		name = ing.GetName()
	}
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "node name is required")
	}
	if _, exists := c.s.members[name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "node %q already joined", name)
	}
	placement := clusterpb.Placement_PLACEMENT_INCLUDED
	m := &clusterpb.Member{
		Node:       proto.Clone(req.GetNode()).(*clusterpb.Learner),
		Membership: clusterpb.Membership_MEMBERSHIP_SERVING,
		Placement:  &placement,
		Health:     clusterpb.Health_HEALTH_ALIVE,
	}
	c.s.members[name] = m
	c.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NodeJoined{
			NodeJoined: &clustercontrolpb.NodeJoined{Node: name},
		},
	})
	return proto.Clone(m).(*clusterpb.Member), nil
}

func (c *clusterService) Drain(_ context.Context, req *clustercontrolpb.DrainRequest) (*clusterpb.Member, error) {
	return c.setMembership(req.GetNode(), clusterpb.Membership_MEMBERSHIP_DRAINED, clustercontrolpb.NodeMembership_TO_DRAINED)
}

func (c *clusterService) Undrain(_ context.Context, req *clustercontrolpb.UndrainRequest) (*clusterpb.Member, error) {
	return c.setMembership(req.GetNode(), clusterpb.Membership_MEMBERSHIP_SERVING, clustercontrolpb.NodeMembership_TO_SERVING)
}

func (c *clusterService) setMembership(node string, to clusterpb.Membership, evTo clustercontrolpb.NodeMembership_To) (*clusterpb.Member, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	m, ok := c.s.members[normalizeID(node)]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such node %q", node)
	}
	m.Membership = to
	c.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NodeMembership{
			NodeMembership: &clustercontrolpb.NodeMembership{Node: node, To: evTo},
		},
	})
	return proto.Clone(m).(*clusterpb.Member), nil
}

func (c *clusterService) Exclude(_ context.Context, req *clustercontrolpb.ExcludeRequest) (*clusterpb.Member, error) {
	return c.setPlacement(req.GetNode(), clusterpb.Placement_PLACEMENT_EXCLUDED, clustercontrolpb.NodePlacement_TO_EXCLUDED)
}

func (c *clusterService) Include(_ context.Context, req *clustercontrolpb.IncludeRequest) (*clusterpb.Member, error) {
	return c.setPlacement(req.GetNode(), clusterpb.Placement_PLACEMENT_INCLUDED, clustercontrolpb.NodePlacement_TO_INCLUDED)
}

func (c *clusterService) setPlacement(node string, to clusterpb.Placement, evTo clustercontrolpb.NodePlacement_To) (*clusterpb.Member, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	m, ok := c.s.members[normalizeID(node)]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such node %q", node)
	}
	m.Placement = &to
	c.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NodePlacement{
			NodePlacement: &clustercontrolpb.NodePlacement{Node: node, To: evTo},
		},
	})
	return proto.Clone(m).(*clusterpb.Member), nil
}

func (c *clusterService) Leave(_ context.Context, req *clustercontrolpb.LeaveRequest) (*clustercontrolpb.LeaveAnswer, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	name := normalizeID(req.GetNode())
	if _, ok := c.s.members[name]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such node %q", name)
	}
	delete(c.s.members, name)
	c.s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NodeLeft{
			NodeLeft: &clustercontrolpb.NodeLeft{Node: name},
		},
	})
	return &clustercontrolpb.LeaveAnswer{Left: name}, nil
}

func (c *clusterService) Nodes(_ context.Context, _ *clustercontrolpb.NodesRequest) (*clustercontrolpb.NodesAnswer, error) {
	c.s.mu.RLock()
	defer c.s.mu.RUnlock()
	ans := &clustercontrolpb.NodesAnswer{}
	if c.s.leader != "" {
		l := c.s.leader
		ans.Leader = &l
	}
	for _, ctrl := range c.s.controls {
		ans.Controls = append(ans.Controls, proto.Clone(ctrl).(*clusterpb.Control))
	}
	for _, m := range c.s.members {
		ans.Members = append(ans.Members, proto.Clone(m).(*clusterpb.Member))
	}
	sort.Slice(ans.Controls, func(i, j int) bool { return ans.Controls[i].GetName() < ans.Controls[j].GetName() })
	sort.Slice(ans.Members, func(i, j int) bool { return extractMemberName(ans.Members[i]) < extractMemberName(ans.Members[j]) })
	return ans, nil
}

func (c *clusterService) Node(_ context.Context, req *clustercontrolpb.NodeRequest) (*clustercontrolpb.NodeAnswer, error) {
	c.s.mu.RLock()
	defer c.s.mu.RUnlock()
	name := normalizeID(req.GetNode())
	if ctrl, ok := c.s.controls[name]; ok {
		return &clustercontrolpb.NodeAnswer{
			Node: &clustercontrolpb.NodeAnswer_Control{Control: proto.Clone(ctrl).(*clusterpb.Control)},
		}, nil
	}
	if m, ok := c.s.members[name]; ok {
		return &clustercontrolpb.NodeAnswer{
			Node: &clustercontrolpb.NodeAnswer_Member{Member: proto.Clone(m).(*clusterpb.Member)},
		}, nil
	}
	return nil, status.Errorf(codes.NotFound, "no such node %q", name)
}

func (c *clusterService) Leadership(_ *clustercontrolpb.LeadershipRequest, stream clustercontrolpb.Cluster_LeadershipServer) error {
	c.s.mu.RLock()
	var leader *clusterpb.Control
	if ctrl, ok := c.s.controls[c.s.leader]; ok {
		leader = proto.Clone(ctrl).(*clusterpb.Control)
	}
	c.s.mu.RUnlock()
	if leader != nil {
		if err := stream.Send(&clustercontrolpb.LeadershipAnswer{Leader: leader}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func (c *clusterService) Events(req *clustercontrolpb.EventsRequest, stream clustercontrolpb.Cluster_EventsServer) error {
	after := req.GetAfter()
	follow := req.GetFollow()
	machineFilter := req.GetMachine()
	nodeFilter := req.GetNode()
	dropMidStream := c.s.Faults.shouldDropNextStream()

	c.s.mu.Lock()
	var backlog []*clustercontrolpb.Event
	for _, ev := range c.s.events {
		if ev.GetAt() <= after {
			continue
		}
		if !eventMatches(ev, machineFilter, nodeFilter) {
			continue
		}
		backlog = append(backlog, proto.Clone(ev).(*clustercontrolpb.Event))
	}
	var sub *eventSub
	if follow {
		sub = &eventSub{
			ch:      make(chan *clustercontrolpb.Event, 256),
			dropCh:  make(chan struct{}),
			machine: machineFilter,
			node:    nodeFilter,
		}
		c.s.eventSubs[sub] = struct{}{}
	}
	c.s.mu.Unlock()

	if sub != nil {
		defer func() {
			c.s.mu.Lock()
			delete(c.s.eventSubs, sub)
			c.s.mu.Unlock()
		}()
	}

	lastSent := after
	sent := 0
	for _, ev := range backlog {
		if err := stream.Send(ev); err != nil {
			return err
		}
		lastSent = ev.GetAt()
		sent++
		if dropMidStream && sent >= 1 {
			return status.Error(codes.Unavailable, "injected Events stream disconnect")
		}
	}

	if !follow {
		return nil
	}
	if dropMidStream {
		// Wait briefly for either one live event to arrive (and then drop after
		// delivering it) or context cancellation.
		select {
		case <-stream.Context().Done():
			return nil
		case <-sub.dropCh:
			return status.Error(codes.Unavailable, "Events stream dropped")
		case ev := <-sub.ch:
			if ev.GetAt() > lastSent {
				_ = stream.Send(ev)
			}
			return status.Error(codes.Unavailable, "injected Events stream disconnect")
		case <-time.After(25 * time.Millisecond):
			return status.Error(codes.Unavailable, "injected Events stream disconnect")
		}
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-sub.dropCh:
			return status.Error(codes.Unavailable, "Events stream dropped")
		case ev := <-sub.ch:
			if ev.GetAt() <= lastSent {
				continue
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
			lastSent = ev.GetAt()
		}
	}
}

func (c *clusterService) Version(_ context.Context, _ *clustercontrolpb.VersionRequest) (*clustercontrolpb.VersionAnswer, error) {
	return &clustercontrolpb.VersionAnswer{
		Build: defaultBuildVersion,
		Rules: 9,
	}, nil
}

func (c *clusterService) Pool(_ context.Context, _ *clustercontrolpb.PoolRequest) (*clustercontrolpb.PoolAnswer, error) {
	c.s.mu.RLock()
	defer c.s.mu.RUnlock()
	var total uint64
	var used uint64
	for _, m := range c.s.members {
		total += m.GetPool()
		if m.GetPool() >= m.GetPoolFree() {
			used += m.GetPool() - m.GetPoolFree()
		}
	}
	return &clustercontrolpb.PoolAnswer{
		Volumes: []*clustercontrolpb.PoolVolumeSeen{
			{Volume: "vol-mock-0", Size: total, Used: used},
		},
	}, nil
}

func (c *clusterService) Totals(_ context.Context, _ *clustercontrolpb.TotalsRequest) (*clustercontrolpb.Totals, error) {
	c.s.mu.RLock()
	defer c.s.mu.RUnlock()
	t := &clustercontrolpb.Totals{
		Machines: uint32(len(c.s.machines)),
	}
	for _, m := range c.s.members {
		if m.GetNode().GetWorker() == nil {
			continue
		}
		t.Workers++
		t.Cpus += uint64(m.GetCpus())
		t.Memory += m.GetMemoryTotal()
		t.MemoryUsed += m.GetMemoryInUse()
		t.Pool += m.GetPool()
		if m.GetPool() >= m.GetPoolFree() {
			t.PoolUsed += m.GetPool() - m.GetPoolFree()
		}
	}
	return t, nil
}
