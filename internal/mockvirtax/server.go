// Package mockvirtax provides a realistic, concurrency-safe in-process gRPC
// mock of the Virtax v0.1.19 control plane and worker Hosted service.
//
// It implements Virtax's generated protobuf/gRPC server interfaces directly
// over either google.golang.org/grpc/test/bufconn or a local TCP listener,
// enforcing machine lifecycle transitions, copy-on-write point depth limits
// (default max depth 8), pin tracking, write-only secret stores, monotonic
// Raft-indexed Cluster/Events replay + follow, and configurable latency and
// fault-injection profiles.
package mockvirtax

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	fspb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/fs"
	guestservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/guest_service"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	hostservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host_service"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	secretpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/secret"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultMaxLayerDepth matches Virtax's verified copy-on-write snapshot
	// chain depth limit.
	DefaultMaxLayerDepth = 8
	bufconnBufferSize    = 1 << 20 // 1 MiB
	defaultBuildVersion  = "v0.1.19-mock"
)

// LatencyProfile models operation latencies on the mock control plane.
type LatencyProfile struct {
	Name           string
	ColdBootOCI    time.Duration
	Capture        time.Duration
	StartFromPoint time.Duration
	Hibernate      time.Duration
	WakePinned     time.Duration
	WakeUnpinned   time.Duration
	LiveMoveTotal  time.Duration
	LiveMovePause  time.Duration
	DiskCopy       time.Duration
	Exec           time.Duration
}

// ProfileInstant disables simulated latency for fast unit and -race tests.
var ProfileInstant = LatencyProfile{
	Name: "instant",
}

// ProfileBareMetal encodes Virtax's verified bare-metal benchmarks from
// docs.virtax.dev/internals/performance.md (2x EPYC 9354, NVMe/TCP pool).
// Use Scale to compress durations cleanly in automated test suites.
var ProfileBareMetal = LatencyProfile{
	Name:           "bare-metal",
	ColdBootOCI:    685 * time.Millisecond,
	Capture:        118 * time.Millisecond,
	StartFromPoint: 87 * time.Millisecond,
	Hibernate:      155 * time.Millisecond,
	WakePinned:     93 * time.Millisecond,
	WakeUnpinned:   180 * time.Millisecond,
	LiveMoveTotal:  124 * time.Millisecond,
	LiveMovePause:  31 * time.Millisecond,
	DiskCopy:       52 * time.Millisecond,
	Exec:           6 * time.Millisecond,
}

// Scale returns a copy of p with every duration multiplied by factor.
func (p LatencyProfile) Scale(factor float64) LatencyProfile {
	if factor <= 0 {
		return ProfileInstant
	}
	scale := func(d time.Duration) time.Duration {
		return time.Duration(float64(d) * factor)
	}
	return LatencyProfile{
		Name:           fmt.Sprintf("%s@%.3fx", p.Name, factor),
		ColdBootOCI:    scale(p.ColdBootOCI),
		Capture:        scale(p.Capture),
		StartFromPoint: scale(p.StartFromPoint),
		Hibernate:      scale(p.Hibernate),
		WakePinned:     scale(p.WakePinned),
		WakeUnpinned:   scale(p.WakeUnpinned),
		LiveMoveTotal:  scale(p.LiveMoveTotal),
		LiveMovePause:  scale(p.LiveMovePause),
		DiskCopy:       scale(p.DiskCopy),
		Exec:           scale(p.Exec),
	}
}

// ExecHandler executes a simulated command for Inside.Exec.
type ExecHandler func(ctx context.Context, machine *clusterpb.Placed, start *insidepb.ExecStart, stdin []byte) (stdout, stderr []byte, exitCode int32, err error)

// GuestCallHandler handles Inside.Call and Hosted.Call invocations against a
// machine's guest service.
type GuestCallHandler func(ctx context.Context, machine *clusterpb.Placed, service, method string, payload []byte) ([]byte, error)

type serverConfig struct {
	profile             LatencyProfile
	maxLayerDepth       int
	bearerToken         string
	beforeCaptureLimit  time.Duration
	seedDefaultTopology bool
}

// Option customizes a mockvirtax Server.
type Option func(*serverConfig)

// WithLatencyProfile sets the simulated latency profile.
func WithLatencyProfile(p LatencyProfile) Option {
	return func(c *serverConfig) {
		c.profile = p
	}
}

// WithMaxLayerDepth overrides the copy-on-write point depth limit (default 8).
func WithMaxLayerDepth(depth int) Option {
	return func(c *serverConfig) {
		if depth > 0 {
			c.maxLayerDepth = depth
		}
	}
}

// WithBearerToken requires "authorization: Bearer <token>" on all RPCs.
func WithBearerToken(token string) Option {
	return func(c *serverConfig) {
		c.bearerToken = token
	}
}

// WithBeforeCaptureTimeout sets the timeout threshold for the simulated
// before-capture guest service hook (default 5s, matching virtax-init).
func WithBeforeCaptureTimeout(d time.Duration) Option {
	return func(c *serverConfig) {
		if d > 0 {
			c.beforeCaptureLimit = d
		}
	}
}

// WithoutDefaultTopology disables seeding control-1, worker-1, and worker-2.
func WithoutDefaultTopology() Option {
	return func(c *serverConfig) {
		c.seedDefaultTopology = false
	}
}

// FaultController exposes thread-safe fault-injection hooks for tests.
type FaultController struct {
	s *Server

	mu                    sync.Mutex
	dropNextEventStreams  int
	unavailableCounts  map[string]int
	beforeCaptureDelay time.Duration
	exhaustedWorkers   map[string]bool
}

// DropNextEventsStreams causes the next n Cluster/Events subscriptions to
// disconnect mid-stream with codes.Unavailable after sending at least one
// event (or immediately if no events remain).
func (f *FaultController) DropNextEventsStreams(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n < 0 {
		n = 0
	}
	f.dropNextEventStreams = n
}

// DropActiveEventsStreams immediately terminates all currently connected
// Cluster/Events follow streams with codes.Unavailable.
func (f *FaultController) DropActiveEventsStreams() {
	f.s.mu.Lock()
	subs := make([]*eventSub, 0, len(f.s.eventSubs))
	for sub := range f.s.eventSubs {
		subs = append(subs, sub)
	}
	f.s.mu.Unlock()
	for _, sub := range subs {
		sub.drop()
	}
}

// InjectUnavailable makes the next count calls matching fullMethod (or "*" for
// any method) fail with codes.Unavailable.
func (f *FaultController) InjectUnavailable(fullMethod string, count int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if count <= 0 {
		delete(f.unavailableCounts, fullMethod)
		return
	}
	f.unavailableCounts[fullMethod] = count
}

// InjectBeforeCaptureTimeout simulates a slow or hanging before-capture hook.
// When d exceeds the server's before-capture limit (default 5s), Capture fails
// with codes.DeadlineExceeded after honoring context cancellation.
func (f *FaultController) InjectBeforeCaptureTimeout(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeCaptureDelay = d
}

// SetWorkerCapacityExhausted toggles simulated capacity exhaustion on node.
func (f *FaultController) SetWorkerCapacityExhausted(node string, exhausted bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if exhausted {
		f.exhaustedWorkers[node] = true
	} else {
		delete(f.exhaustedWorkers, node)
	}
}

func (f *FaultController) shouldDropNextStream() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dropNextEventStreams > 0 {
		f.dropNextEventStreams--
		return true
	}
	return false
}

func (f *FaultController) consumeUnavailable(fullMethod string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.unavailableCounts[fullMethod]; n > 0 {
		if n == 1 {
			delete(f.unavailableCounts, fullMethod)
		} else {
			f.unavailableCounts[fullMethod] = n - 1
		}
		return status.Errorf(codes.Unavailable, "injected transient unavailable for %s", fullMethod)
	}
	if n := f.unavailableCounts["*"]; n > 0 {
		if n == 1 {
			delete(f.unavailableCounts, "*")
		} else {
			f.unavailableCounts["*"] = n - 1
		}
		return status.Errorf(codes.Unavailable, "injected transient unavailable for %s", fullMethod)
	}
	return nil
}

func (f *FaultController) captureDelay() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.beforeCaptureDelay
}

func (f *FaultController) isWorkerExhausted(node string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exhaustedWorkers[node]
}

type eventSub struct {
	ch       chan *clustercontrolpb.Event
	dropCh   chan struct{}
	dropOnce sync.Once
	machine  string
	node     string
}

func (e *eventSub) drop() {
	e.dropOnce.Do(func() {
		close(e.dropCh)
	})
}

type storedSecret struct {
	value []byte
	setAt *timestamppb.Timestamp
}

type secretStoreRecord struct {
	store   *machinepb.SecretStore
	secrets map[string]storedSecret
}

type moveSub struct {
	ch        chan *machinecontrolpb.MoveProgress
	closeOnce sync.Once
}

func (m *moveSub) close() {
	m.closeOnce.Do(func() {
		close(m.ch)
	})
}

// Server is an in-process Virtax v0.1.19 mock control plane and Hosted server.
type Server struct {
	cfg     serverConfig
	grpcSrv *grpc.Server
	bufLis  *bufconn.Listener
	tcpLis  net.Listener
	Faults  *FaultController

	serveWG sync.WaitGroup
	stopped atomic.Bool

	mu            sync.RWMutex
	leader        string
	controls      map[string]*clusterpb.Control
	members       map[string]*clusterpb.Member
	machines      map[string]*clusterpb.Placed
	machineDepth  map[string]int
	machineLogs   map[string][]*insidepb.Line
	machineFiles  map[string]map[string]*mockFile
	logSubs       map[string]map[chan *insidepb.Line]struct{}
	disks         map[string]*machinepb.Disk
	diskDepth     map[string]int
	points        map[string]*machinepb.Point
	pointDepth    map[string]int
	networks      map[string]*machinepb.Network
	hosts         map[string]*clusterpb.Host
	hostServices  map[string]*clusterpb.HostService
	guestServices map[string]*clusterpb.GuestService
	secretStores  map[string]*secretStoreRecord
	nextIPOctet   int

	events    []*clustercontrolpb.Event
	nextAt    uint64
	eventSubs map[*eventSub]struct{}
	moveSubs  map[string]map[*moveSub]struct{}

	execHandler      ExecHandler
	guestCallHandler GuestCallHandler
	wakeCount        atomic.Int64
}

func newServer(opts ...Option) *Server {
	cfg := serverConfig{
		profile:             ProfileInstant,
		maxLayerDepth:       DefaultMaxLayerDepth,
		beforeCaptureLimit:  5 * time.Second,
		seedDefaultTopology: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	s := &Server{
		cfg:           cfg,
		controls:      make(map[string]*clusterpb.Control),
		members:       make(map[string]*clusterpb.Member),
		machines:      make(map[string]*clusterpb.Placed),
		machineDepth:  make(map[string]int),
		machineLogs:   make(map[string][]*insidepb.Line),
		machineFiles:  make(map[string]map[string]*mockFile),
		logSubs:       make(map[string]map[chan *insidepb.Line]struct{}),
		disks:         make(map[string]*machinepb.Disk),
		diskDepth:     make(map[string]int),
		points:        make(map[string]*machinepb.Point),
		pointDepth:    make(map[string]int),
		networks:      make(map[string]*machinepb.Network),
		hosts:         make(map[string]*clusterpb.Host),
		hostServices:  make(map[string]*clusterpb.HostService),
		guestServices: make(map[string]*clusterpb.GuestService),
		secretStores:  make(map[string]*secretStoreRecord),
		nextIPOctet:   2,
		eventSubs:     make(map[*eventSub]struct{}),
		moveSubs:      make(map[string]map[*moveSub]struct{}),
	}
	s.Faults = &FaultController{
		s:                 s,
		unavailableCounts: make(map[string]int),
		exhaustedWorkers:  make(map[string]bool),
	}

	if cfg.seedDefaultTopology {
		s.seedTopology()
	}

	grpcSrv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(s.unaryInterceptor()),
		grpc.ChainStreamInterceptor(s.streamInterceptor()),
	)
	s.grpcSrv = grpcSrv

	machinecontrolpb.RegisterMachineServer(grpcSrv, &machineService{s: s})
	diskpb.RegisterDiskServer(grpcSrv, &diskService{s: s})
	pointpb.RegisterPointServer(grpcSrv, &pointService{s: s})
	networkpb.RegisterNetworkServer(grpcSrv, &networkService{s: s})
	hostpb.RegisterHostServer(grpcSrv, &hostService{s: s})
	insidepb.RegisterInsideServer(grpcSrv, &insideService{s: s})
	clustercontrolpb.RegisterClusterServer(grpcSrv, &clusterService{s: s})
	hostservicepb.RegisterHostServiceServer(grpcSrv, &hostServiceRegistry{s: s})
	guestservicepb.RegisterGuestServiceServer(grpcSrv, &guestServiceRegistry{s: s})
	secretpb.RegisterSecretServer(grpcSrv, &secretService{s: s})
	fspb.RegisterFsServer(grpcSrv, &fsService{s: s})
	clusterpb.RegisterHostedServer(grpcSrv, &hostedService{s: s})

	return s
}

func (s *Server) seedTopology() {
	build := defaultBuildVersion
	ctrlCpus := uint32(8)
	ctrlMem := uint64(32) << 30
	s.controls["control-1"] = &clusterpb.Control{
		Name:        "control-1",
		At:          "10.0.0.1:7400",
		Build:       &build,
		Cpus:        &ctrlCpus,
		MemoryTotal: &ctrlMem,
		Has:         &machinepb.Has{Architecture: machinepb.Architecture_ARCHITECTURE_X86_64},
	}
	s.leader = "control-1"

	for _, spec := range []struct {
		name string
		at   string
	}{
		{name: "worker-1", at: "10.0.0.11:7401"},
		{name: "worker-2", at: "10.0.0.12:7401"},
	} {
		s.addWorkerLocked(spec.name, spec.at, 64, uint64(256)<<30, machinepb.Architecture_ARCHITECTURE_X86_64)
	}
}

func (s *Server) addWorkerLocked(name, at string, cpus uint32, memBytes uint64, arch machinepb.Architecture) *clusterpb.Member {
	build := defaultBuildVersion
	memUsed := uint64(4) << 30
	pool := uint64(2) << 40
	poolFree := uint64(1800) << 30
	placement := clusterpb.Placement_PLACEMENT_INCLUDED
	m := &clusterpb.Member{
		Node: &clusterpb.Learner{
			Kind: &clusterpb.Learner_Worker{
				Worker: &clusterpb.Worker{Name: name, At: at},
			},
		},
		Membership:  clusterpb.Membership_MEMBERSHIP_SERVING,
		Placement:   &placement,
		Health:      clusterpb.Health_HEALTH_ALIVE,
		Build:       &build,
		Cpus:        &cpus,
		MemoryTotal: &memBytes,
		MemoryInUse: &memUsed,
		Pool:        &pool,
		PoolFree:    &poolFree,
		Has:         &machinepb.Has{Architecture: arch},
	}
	s.members[name] = m
	return proto.Clone(m).(*clusterpb.Member)
}

// NewBufconnServer starts an in-memory gRPC server backed by bufconn.
func NewBufconnServer(opts ...Option) *Server {
	s := newServer(opts...)
	s.bufLis = bufconn.Listen(bufconnBufferSize)
	s.serveWG.Add(1)
	go func() {
		defer s.serveWG.Done()
		_ = s.grpcSrv.Serve(s.bufLis)
	}()
	return s
}

// NewTCPServer starts a local TCP gRPC server bound to addr (e.g. "127.0.0.1:0").
func NewTCPServer(addr string, opts ...Option) (*Server, error) {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("mockvirtax: listen %q: %w", addr, err)
	}
	s := newServer(opts...)
	s.tcpLis = lis
	s.serveWG.Add(1)
	go func() {
		defer s.serveWG.Done()
		_ = s.grpcSrv.Serve(lis)
	}()
	return s, nil
}

// Addr returns the TCP address when started via NewTCPServer, or "bufnet" for
// bufconn servers.
func (s *Server) Addr() string {
	if s.tcpLis != nil {
		return s.tcpLis.Addr().String()
	}
	return "passthrough:///bufnet"
}

// DialContext returns a bufconn context dialer when available, or nil for TCP servers.
func (s *Server) DialContext() func(context.Context, string) (net.Conn, error) {
	if s.bufLis == nil {
		return nil
	}
	return func(ctx context.Context, _ string) (net.Conn, error) {
		return s.bufLis.DialContext(ctx)
	}
}

// Client constructs a *virtax.Client connected to this mock server. Extra
// virtax.Option values are appended after the transport and auth options.
func (s *Server) Client(opts ...virtax.Option) (*virtax.Client, error) {
	baseOpts := []virtax.Option{virtax.WithInsecure()}
	if s.bufLis != nil {
		baseOpts = append(baseOpts, virtax.WithContextDialer(s.DialContext()))
	}
	if s.cfg.bearerToken != "" {
		baseOpts = append(baseOpts, virtax.WithToken(s.cfg.bearerToken))
	}
	baseOpts = append(baseOpts, opts...)
	return virtax.New(s.Addr(), baseOpts...)
}

// Close stops the gRPC server, drops active streams, closes listeners, and
// waits for the serve goroutine to exit cleanly.
func (s *Server) Close() {
	if !s.stopped.CompareAndSwap(false, true) {
		return
	}
	s.Faults.DropActiveEventsStreams()
	s.grpcSrv.Stop()
	if s.bufLis != nil {
		_ = s.bufLis.Close()
	}
	if s.tcpLis != nil {
		_ = s.tcpLis.Close()
	}
	s.serveWG.Wait()
}

// AddWorker registers an additional healthy worker node and emits NodeJoined.
func (s *Server) AddWorker(name, at string, cpus uint32, memBytes uint64, arch machinepb.Architecture) *clusterpb.Member {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.addWorkerLocked(name, at, cpus, memBytes, arch)
	s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_NodeJoined{
			NodeJoined: &clustercontrolpb.NodeJoined{Node: name},
		},
	})
	return m
}

// RegisterHostService registers a HostService definition exposed via HostService/Get & List.
func (s *Server) RegisterHostService(svc *clusterpb.HostService) {
	if svc == nil || svc.GetName() == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hostServices[svc.GetName()] = proto.Clone(svc).(*clusterpb.HostService)
}

// RegisterGuestService registers a GuestService definition exposed via GuestService/Get & List.
func (s *Server) RegisterGuestService(svc *clusterpb.GuestService) {
	if svc == nil || svc.GetName() == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guestServices[svc.GetName()] = proto.Clone(svc).(*clusterpb.GuestService)
}

// SetExecHandler installs a custom handler for Inside.Exec.
func (s *Server) SetExecHandler(fn ExecHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execHandler = fn
}

// SetGuestCallHandler installs a custom handler for Inside.Call and Hosted.Call.
func (s *Server) SetGuestCallHandler(fn GuestCallHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guestCallHandler = fn
}

// AppendMachineLog appends a log line to a machine's ring buffer for Inside.Logs
// and forwards it immediately to any active follow subscribers.
func (s *Server) AppendMachineLog(machineID string, stream insidepb.Line_Stream, text string) {
	line := &insidepb.Line{
		At:     timestamppb.Now(),
		Stream: stream,
		Line:   text,
	}
	s.mu.Lock()
	s.machineLogs[machineID] = append(s.machineLogs[machineID], line)
	subs := s.logSubs[machineID]
	for ch := range subs {
		select {
		case ch <- proto.Clone(line).(*insidepb.Line):
		default:
		}
	}
	s.mu.Unlock()
}

// SimulateWakeOnRequest models Virtax ingress waking a hibernated machine when
// an HTTP/TLS/PASS request hits a Host configured with wakes=true.
// Per Virtax v0.1.19 semantics, wakes applies only to Host ingress modes
// (MODE_HTTP, MODE_TLS, MODE_PASS), not SSH gateways or raw internal TCP traffic.
func (s *Server) SimulateWakeOnRequest(ctx context.Context, hostnameOrID string) (*clusterpb.Placed, error) {
	s.mu.RLock()
	var host *clusterpb.Host
	for _, h := range s.hosts {
		if h.GetId() == hostnameOrID || h.GetHostname() == hostnameOrID {
			host = proto.Clone(h).(*clusterpb.Host)
			break
		}
	}
	s.mu.RUnlock()
	if host == nil {
		return nil, status.Errorf(codes.NotFound, "no such host %q", hostnameOrID)
	}
	switch host.GetMode() {
	case clusterpb.Mode_MODE_HTTP, clusterpb.Mode_MODE_TLS, clusterpb.Mode_MODE_PASS:
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "host %q mode %s does not support wake-on-request", host.GetHostname(), host.GetMode())
	}
	targetID := host.GetTo().GetMachine()
	if targetID == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "host %q has no target machine", host.GetHostname())
	}

	s.mu.RLock()
	m, ok := s.machines[targetID]
	var phase machinepb.Phase
	if ok {
		phase = m.GetPhase()
	}
	s.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such target machine %q", targetID)
	}
	if phase == machinepb.Phase_PHASE_RUNNING {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return proto.Clone(s.machines[targetID]).(*clusterpb.Placed), nil
	}
	if !host.GetWakes() {
		return nil, status.Errorf(codes.FailedPrecondition, "host %q has wakes=false and machine %q is %s", host.GetHostname(), targetID, phase)
	}
	if phase != machinepb.Phase_PHASE_HIBERNATED {
		return nil, status.Errorf(codes.FailedPrecondition, "machine %q cannot wake from phase %s", targetID, phase)
	}

	s.wakeCount.Add(1)
	ms := &machineService{s: s}
	if _, err := ms.Wake(ctx, &machinecontrolpb.WakeRequest{Machine: targetID}); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return proto.Clone(s.machines[targetID]).(*clusterpb.Placed), nil
}

// WakeOnRequestCount returns how many times SimulateWakeOnRequest woke a machine.
func (s *Server) WakeOnRequestCount() int64 {
	return s.wakeCount.Load()
}

// SimulateMachineExit transitions a running/paused machine to PHASE_STOPPED
// with the given exit code or signal and emits a MachinePhase event.
func (s *Server) SimulateMachineExit(machineID string, code int32, signal string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := normalizeID(machineID)
	mc, ok := s.machines[id]
	if !ok {
		return status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	from := mc.GetPhase()
	mc.Phase = machinepb.Phase_PHASE_STOPPED
	mc.Wanted = machinepb.Phase_PHASE_STOPPED
	if signal != "" {
		mc.Ended = &clusterpb.Placed_Signal{Signal: signal}
	} else {
		mc.Ended = &clusterpb.Placed_Code{Code: code}
	}
	s.emitEventLocked(&clustercontrolpb.Event{
		What: &clustercontrolpb.Event_MachinePhase{
			MachinePhase: &clustercontrolpb.MachinePhase{
				Machine: id,
				From:    from,
				To:      machinepb.Phase_PHASE_STOPPED,
			},
		},
	})
	return nil
}

// MachineDepth returns the current CoW layer depth tracked for machineID.
func (s *Server) MachineDepth(machineID string) (int, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.machineDepth[machineID]
	return d, ok
}

// PointDepth returns the CoW layer depth tracked for pointID.
func (s *Server) PointDepth(pointID string) (int, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.pointDepth[pointID]
	return d, ok
}

// EventCount returns the total number of Raft-indexed events recorded.
func (s *Server) EventCount() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextAt
}

// GetSecretValueForTest reads a stored secret's raw bytes inside test code
// (the gRPC Secret API itself never exposes secret values).
func (s *Server) GetSecretValueForTest(storeID, name string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.secretStores[storeID]
	if !ok {
		return nil, false
	}
	sec, ok := rec.secrets[name]
	if !ok {
		return nil, false
	}
	cp := make([]byte, len(sec.value))
	copy(cp, sec.value)
	return cp, true
}

func (s *Server) unaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := s.checkAuth(ctx); err != nil {
			return nil, err
		}
		if err := s.Faults.consumeUnavailable(info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func (s *Server) streamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := s.checkAuth(ss.Context()); err != nil {
			return err
		}
		if err := s.Faults.consumeUnavailable(info.FullMethod); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (s *Server) checkAuth(ctx context.Context) error {
	if s.cfg.bearerToken == "" {
		return nil
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization header")
	}
	want := "Bearer " + s.cfg.bearerToken
	for _, v := range vals {
		if v == want {
			return nil
		}
	}
	return status.Error(codes.Unauthenticated, "invalid bearer token")
}

func (s *Server) emitEventLocked(ev *clustercontrolpb.Event) uint64 {
	s.nextAt++
	ev.At = s.nextAt
	if ev.Time == nil {
		ev.Time = timestamppb.Now()
	}
	cloned := proto.Clone(ev).(*clustercontrolpb.Event)
	s.events = append(s.events, cloned)

	for sub := range s.eventSubs {
		if !eventMatches(cloned, sub.machine, sub.node) {
			continue
		}
		select {
		case sub.ch <- proto.Clone(cloned).(*clustercontrolpb.Event):
		default:
			// Slow consumer: drop so it reconnects from its Raft `after` cursor
			// without blocking mutations.
			sub.drop()
		}
	}
	return ev.At
}

func (s *Server) publishMoveProgress(machineID string, p *machinecontrolpb.MoveProgress) {
	s.mu.RLock()
	subs := make([]*moveSub, 0, len(s.moveSubs[machineID]))
	for sub := range s.moveSubs[machineID] {
		subs = append(subs, sub)
	}
	s.mu.RUnlock()
	for _, sub := range subs {
		select {
		case sub.ch <- proto.Clone(p).(*machinecontrolpb.MoveProgress):
		default:
		}
	}
}

func (s *Server) pickWorkerLocked(preferred string, exclude string) (string, error) {
	if preferred != "" {
		m, ok := s.members[preferred]
		if !ok {
			return "", status.Errorf(codes.NotFound, "no such worker %q", preferred)
		}
		if m.GetMembership() != clusterpb.Membership_MEMBERSHIP_SERVING || m.GetHealth() != clusterpb.Health_HEALTH_ALIVE {
			return "", status.Errorf(codes.FailedPrecondition, "worker %q is not serving/alive", preferred)
		}
		if s.Faults.isWorkerExhausted(preferred) {
			return "", status.Errorf(codes.ResourceExhausted, "no room on worker %q", preferred)
		}
		return preferred, nil
	}

	var candidates []string
	for name, m := range s.members {
		if name == exclude {
			continue
		}
		if m.GetNode().GetWorker() == nil {
			continue
		}
		if m.GetMembership() != clusterpb.Membership_MEMBERSHIP_SERVING || m.GetHealth() != clusterpb.Health_HEALTH_ALIVE {
			continue
		}
		if m.Placement != nil && *m.Placement == clusterpb.Placement_PLACEMENT_EXCLUDED {
			continue
		}
		if s.Faults.isWorkerExhausted(name) {
			continue
		}
		candidates = append(candidates, name)
	}
	if len(candidates) == 0 {
		return "", status.Error(codes.ResourceExhausted, "no room on any eligible worker")
	}
	// Deterministic selection: pick worker with fewest placed machines, tie-breaking by name.
	counts := make(map[string]int, len(candidates))
	for _, mc := range s.machines {
		counts[mc.GetOn()]++
	}
	best := candidates[0]
	for _, c := range candidates[1:] {
		if counts[c] < counts[best] || (counts[c] == counts[best] && c < best) {
			best = c
		}
	}
	return best, nil
}

func (s *Server) allocIPLocked() string {
	octet := s.nextIPOctet
	s.nextIPOctet++
	hi := (octet / 254) % 250
	lo := (octet % 254) + 1
	return fmt.Sprintf("10.244.%d.%d", hi, lo)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newID(prefix string) string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return prefix + "_" + hex.EncodeToString(buf[:])
}

func applyDescribed(name *string, labels *map[string]string, tags *[]string, d *machinepb.Described) {
	if d == nil {
		return
	}
	if d.Name != nil {
		*name = *d.Name
	}
	if d.Labels != nil {
		cp := make(map[string]string, len(d.Labels.GetLabels()))
		for k, v := range d.Labels.GetLabels() {
			cp[k] = v
		}
		*labels = cp
	}
	if d.Tags != nil {
		cp := make([]string, len(d.Tags.GetTags()))
		copy(cp, d.Tags.GetTags())
		*tags = cp
	}
}

func matchesFilter(name string, labels map[string]string, tags []string, m *machinepb.Matching) bool {
	if m == nil {
		return true
	}
	if m.Name != nil && name != *m.Name {
		return false
	}
	for k, v := range m.GetLabels() {
		if labels[k] != v {
			return false
		}
	}
	if len(m.GetTags()) > 0 {
		tagSet := make(map[string]struct{}, len(tags))
		for _, t := range tags {
			tagSet[t] = struct{}{}
		}
		for _, want := range m.GetTags() {
			if _, ok := tagSet[want]; !ok {
				return false
			}
		}
	}
	return true
}

func eventMatches(ev *clustercontrolpb.Event, machineID, node string) bool {
	if machineID == "" && node == "" {
		return true
	}
	if machineID != "" {
		switch w := ev.GetWhat().(type) {
		case *clustercontrolpb.Event_MachineCreated:
			if w.MachineCreated.GetMachine() != machineID {
				return false
			}
		case *clustercontrolpb.Event_MachineRemoved:
			if w.MachineRemoved.GetMachine() != machineID {
				return false
			}
		case *clustercontrolpb.Event_MachinePhase:
			if w.MachinePhase.GetMachine() != machineID {
				return false
			}
		case *clustercontrolpb.Event_MachineMoved:
			if w.MachineMoved.GetMachine() != machineID {
				return false
			}
		case *clustercontrolpb.Event_MachineCalledOff:
			if w.MachineCalledOff.GetMachine() != machineID {
				return false
			}
		case *clustercontrolpb.Event_PointCaptured:
			if w.PointCaptured.GetOf() != machineID {
				return false
			}
		case *clustercontrolpb.Event_PointReady:
			if w.PointReady.GetOf() != machineID {
				return false
			}
		case *clustercontrolpb.Event_PointRemoved:
			if w.PointRemoved.GetOf() != machineID {
				return false
			}
		case *clustercontrolpb.Event_PointFailed:
			if w.PointFailed.GetOf() != machineID {
				return false
			}
		default:
			return false
		}
	}
	if node != "" {
		switch w := ev.GetWhat().(type) {
		case *clustercontrolpb.Event_MachineMoved:
			if w.MachineMoved.GetFrom() != node && w.MachineMoved.GetTo() != node {
				return false
			}
		case *clustercontrolpb.Event_NodeJoined:
			if w.NodeJoined.GetNode() != node {
				return false
			}
		case *clustercontrolpb.Event_NodeLeft:
			if w.NodeLeft.GetNode() != node {
				return false
			}
		case *clustercontrolpb.Event_NodeMembership:
			if w.NodeMembership.GetNode() != node {
				return false
			}
		case *clustercontrolpb.Event_NodeHealth:
			if w.NodeHealth.GetNode() != node {
				return false
			}
		case *clustercontrolpb.Event_NodePlacement:
			if w.NodePlacement.GetNode() != node {
				return false
			}
		case *clustercontrolpb.Event_LeaderElected:
			if w.LeaderElected.GetNode() != node {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func isPointPinnedOn(pt *machinepb.Point, worker string) bool {
	if pt == nil || pt.GetPinned() == nil {
		return false
	}
	for _, w := range pt.GetPinned().GetOn() {
		if w == worker {
			return true
		}
	}
	return false
}

func extractMemberName(m *clusterpb.Member) string {
	if m == nil || m.GetNode() == nil {
		return ""
	}
	if w := m.GetNode().GetWorker(); w != nil {
		return w.GetName()
	}
	if ing := m.GetNode().GetIngress(); ing != nil {
		return ing.GetName()
	}
	return ""
}

func normalizeID(s string) string {
	return strings.TrimSpace(s)
}
