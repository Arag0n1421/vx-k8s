package mockvirtax

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"

	clusterpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/cluster"
	guestservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/guest_service"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	hostservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host_service"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	secretpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/secret"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type hostService struct {
	hostpb.UnimplementedHostServer
	s *Server
}

func (h *hostService) Create(_ context.Context, req *hostpb.CreateRequest) (*clusterpb.Host, error) {
	if req.GetHostname() == "" {
		return nil, status.Error(codes.InvalidArgument, "hostname is required")
	}
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	for _, existing := range h.s.hosts {
		if existing.GetHostname() == req.GetHostname() {
			return nil, status.Errorf(codes.AlreadyExists, "hostname %q already taken", req.GetHostname())
		}
	}
	id := newID("hst")
	host := &clusterpb.Host{
		Id:            id,
		Hostname:      req.GetHostname(),
		Mode:          req.GetMode(),
		To:            proto.Clone(req.GetTo()).(*clusterpb.HostTarget),
		ProxyProtocol: req.ProxyProtocol,
		Resolves:      true,
		Ready:         true,
		Made:          timestamppb.Now(),
		Wakes:         req.GetWakes(),
	}
	if req.GetFrom() != nil {
		host.From = append([]string(nil), req.GetFrom().GetBlocks()...)
	}
	if req.GetCertificate() != nil && req.GetCertificate().GetCertificate() != "" {
		cert := req.GetCertificate().GetCertificate()
		host.Certificate = &cert
	}
	applyDescribed(&host.Name, &host.Labels, &host.Tags, req.GetDescribed())
	h.s.hosts[id] = host
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) Get(_ context.Context, req *hostpb.GetRequest) (*clusterpb.Host, error) {
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) List(_ context.Context, req *hostpb.ListRequest) (*hostpb.ListAnswer, error) {
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	var out []*clusterpb.Host
	for _, host := range h.s.hosts {
		if req.Machine != nil && host.GetTo().GetMachine() != *req.Machine {
			continue
		}
		if req.Certificate != nil && host.GetCertificate() != *req.Certificate {
			continue
		}
		if !matchesFilter(host.GetName(), host.GetLabels(), host.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(host).(*clusterpb.Host))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &hostpb.ListAnswer{Hosts: out}, nil
}

func (h *hostService) Update(_ context.Context, req *hostpb.UpdateRequest) (*clusterpb.Host, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	applyDescribed(&host.Name, &host.Labels, &host.Tags, req.GetDescribed())
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) Point(_ context.Context, req *hostpb.PointRequest) (*clusterpb.Host, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	host.To = proto.Clone(req.GetTo()).(*clusterpb.HostTarget)
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) Certify(_ context.Context, req *hostpb.CertifyRequest) (*clusterpb.Host, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	if req.GetCertificate() != nil && req.GetCertificate().GetCertificate() != "" {
		cert := req.GetCertificate().GetCertificate()
		host.Certificate = &cert
	}
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) Allow(_ context.Context, req *hostpb.AllowRequest) (*clusterpb.Host, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	host.From = append([]string(nil), req.GetFrom().GetBlocks()...)
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) ProxyProtocol(_ context.Context, req *hostpb.ProxyProtocolRequest) (*clusterpb.Host, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	host, ok := h.s.hosts[normalizeID(req.GetHost())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", req.GetHost())
	}
	on := req.GetOn()
	host.ProxyProtocol = &on
	return proto.Clone(host).(*clusterpb.Host), nil
}

func (h *hostService) Ready(ctx context.Context, req *hostpb.ReadyRequest) (*clusterpb.Host, error) {
	return h.Get(ctx, &hostpb.GetRequest{Host: req.GetHost()})
}

func (h *hostService) Remove(_ context.Context, req *hostpb.RemoveRequest) (*hostpb.RemoveAnswer, error) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	id := normalizeID(req.GetHost())
	if _, ok := h.s.hosts[id]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such host %q", id)
	}
	delete(h.s.hosts, id)
	return &hostpb.RemoveAnswer{Removed: id}, nil
}

type insideService struct {
	insidepb.UnimplementedInsideServer
	s *Server
}

func (i *insideService) Exec(stream insidepb.Inside_ExecServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil || start.GetMachine() == "" || start.GetExec() == nil {
		return status.Error(codes.InvalidArgument, "first Exec message must be ExecStart")
	}

	i.s.mu.RLock()
	mc, ok := i.s.machines[normalizeID(start.GetMachine())]
	handler := i.s.execHandler
	var cloned *clusterpb.Placed
	if ok {
		cloned = proto.Clone(mc).(*clusterpb.Placed)
	}
	i.s.mu.RUnlock()
	if !ok {
		return status.Errorf(codes.NotFound, "no such machine %q", start.GetMachine())
	}
	if cloned.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		return status.Errorf(codes.FailedPrecondition, "machine %q is not running (phase %s)", cloned.GetId(), cloned.GetPhase())
	}

	var stdin bytes.Buffer
	for {
		msg, recvErr := stream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			return recvErr
		}
		if t := msg.GetTyped(); t != nil {
			if b := t.GetBytes(); len(b) > 0 {
				stdin.Write(b)
			}
			if t.GetEnd() {
				break
			}
		}
	}

	if err := sleepCtx(stream.Context(), i.s.cfg.profile.Exec); err != nil {
		return status.FromContextError(err).Err()
	}

	var (
		stdout   []byte
		stderr   []byte
		exitCode int32
	)
	if handler != nil {
		stdout, stderr, exitCode, err = handler(stream.Context(), cloned, start, stdin.Bytes())
		if err != nil {
			return err
		}
	} else {
		stdout = []byte(fmt.Sprintf("mock exec %v on %s\n", start.GetExec().GetCommand(), cloned.GetId()))
		if stdin.Len() > 0 {
			stdout = append(stdout, stdin.Bytes()...)
		}
	}

	if len(stdout) > 0 {
		if err := stream.Send(&insidepb.Written{
			Written: &insidepb.Written_Output{Output: stdout},
		}); err != nil {
			return err
		}
	}
	if len(stderr) > 0 {
		if err := stream.Send(&insidepb.Written{
			Written: &insidepb.Written_Errors{Errors: stderr},
		}); err != nil {
			return err
		}
	}
	return stream.Send(&insidepb.Written{
		Written: &insidepb.Written_Exited{
			Exited: &insidepb.Exited{
				Exited: &insidepb.Exited_Code{Code: exitCode},
			},
		},
	})
}

func (i *insideService) Logs(req *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
	id := normalizeID(req.GetMachine())
	i.s.mu.Lock()
	if _, ok := i.s.machines[id]; !ok {
		i.s.mu.Unlock()
		return status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	lines := i.s.machineLogs[id]
	if tail := int(req.GetTail()); tail > 0 && len(lines) > tail {
		lines = lines[len(lines)-tail:]
	}
	cp := make([]*insidepb.Line, len(lines))
	for idx, l := range lines {
		cp[idx] = proto.Clone(l).(*insidepb.Line)
	}
	var sub chan *insidepb.Line
	if req.GetFollow() {
		sub = make(chan *insidepb.Line, 64)
		if i.s.logSubs[id] == nil {
			i.s.logSubs[id] = make(map[chan *insidepb.Line]struct{})
		}
		i.s.logSubs[id][sub] = struct{}{}
	}
	i.s.mu.Unlock()

	if sub != nil {
		defer func() {
			i.s.mu.Lock()
			delete(i.s.logSubs[id], sub)
			if len(i.s.logSubs[id]) == 0 {
				delete(i.s.logSubs, id)
			}
			i.s.mu.Unlock()
		}()
	}

	for _, l := range cp {
		if err := stream.Send(l); err != nil {
			return err
		}
	}
	if !req.GetFollow() {
		return nil
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case l := <-sub:
			if err := stream.Send(l); err != nil {
				return err
			}
		}
	}
}

func (i *insideService) Call(stream insidepb.Inside_CallServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil || start.GetMachine() == "" || start.GetService() == "" {
		return status.Error(codes.InvalidArgument, "first Call message must be CallStart")
	}
	var payload bytes.Buffer
	for {
		msg, recvErr := stream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			return recvErr
		}
		if ch := msg.GetChunk(); ch != nil {
			payload.Write(ch.GetBytes())
		}
	}

	i.s.mu.RLock()
	mc, ok := i.s.machines[normalizeID(start.GetMachine())]
	handler := i.s.guestCallHandler
	var cloned *clusterpb.Placed
	if ok {
		cloned = proto.Clone(mc).(*clusterpb.Placed)
	}
	i.s.mu.RUnlock()
	if !ok {
		return status.Errorf(codes.NotFound, "no such machine %q", start.GetMachine())
	}

	var resp []byte
	if handler != nil {
		resp, err = handler(stream.Context(), cloned, start.GetService(), start.GetMethod(), payload.Bytes())
		if err != nil {
			return err
		}
	}
	return stream.Send(&insidepb.Chunk{Bytes: resp})
}

func (i *insideService) Environment(_ context.Context, req *insidepb.EnvironmentRequest) (*clusterpb.Placed, error) {
	i.s.mu.Lock()
	defer i.s.mu.Unlock()
	mc, ok := i.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	if mc.Inside == nil {
		mc.Inside = &machinepb.Inside{}
	}
	mc.Inside.Environment = proto.Clone(req.GetEnvironment()).(*machinepb.Environment)
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

func (i *insideService) Services(_ context.Context, req *insidepb.ServicesRequest) (*clusterpb.Placed, error) {
	i.s.mu.Lock()
	defer i.s.mu.Unlock()
	mc, ok := i.s.machines[normalizeID(req.GetMachine())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", req.GetMachine())
	}
	if mc.Inside == nil {
		mc.Inside = &machinepb.Inside{}
	}
	mc.Inside.Services = make([]*machinepb.UsesService, 0, len(req.GetServices()))
	for _, svc := range req.GetServices() {
		mc.Inside.Services = append(mc.Inside.Services, proto.Clone(svc).(*machinepb.UsesService))
	}
	return proto.Clone(mc).(*clusterpb.Placed), nil
}

type hostServiceRegistry struct {
	hostservicepb.UnimplementedHostServiceServer
	s *Server
}

func (h *hostServiceRegistry) Get(_ context.Context, req *hostservicepb.GetRequest) (*clusterpb.HostService, error) {
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	svc, ok := h.s.hostServices[normalizeID(req.GetService())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such host service %q", req.GetService())
	}
	return proto.Clone(svc).(*clusterpb.HostService), nil
}

func (h *hostServiceRegistry) List(_ context.Context, _ *hostservicepb.ListRequest) (*hostservicepb.ListAnswer, error) {
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	out := make([]*clusterpb.HostService, 0, len(h.s.hostServices))
	for _, svc := range h.s.hostServices {
		out = append(out, proto.Clone(svc).(*clusterpb.HostService))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return &hostservicepb.ListAnswer{HostServices: out}, nil
}

type guestServiceRegistry struct {
	guestservicepb.UnimplementedGuestServiceServer
	s *Server
}

func (g *guestServiceRegistry) Get(_ context.Context, req *guestservicepb.GetRequest) (*clusterpb.GuestService, error) {
	g.s.mu.RLock()
	defer g.s.mu.RUnlock()
	svc, ok := g.s.guestServices[normalizeID(req.GetService())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such guest service %q", req.GetService())
	}
	return proto.Clone(svc).(*clusterpb.GuestService), nil
}

func (g *guestServiceRegistry) List(_ context.Context, _ *guestservicepb.ListRequest) (*guestservicepb.ListAnswer, error) {
	g.s.mu.RLock()
	defer g.s.mu.RUnlock()
	out := make([]*clusterpb.GuestService, 0, len(g.s.guestServices))
	for _, svc := range g.s.guestServices {
		out = append(out, proto.Clone(svc).(*clusterpb.GuestService))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return &guestservicepb.ListAnswer{GuestServices: out}, nil
}

type secretService struct {
	secretpb.UnimplementedSecretServer
	s *Server
}

func (sc *secretService) CreateStore(_ context.Context, req *secretpb.CreateStoreRequest) (*machinepb.SecretStore, error) {
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	id := newID("sto")
	st := &machinepb.SecretStore{
		Id:   id,
		Made: timestamppb.Now(),
	}
	applyDescribed(&st.Name, &st.Labels, &st.Tags, req.GetDescribed())
	rec := &secretStoreRecord{
		store:   st,
		secrets: make(map[string]storedSecret, len(req.GetSecrets())),
	}
	now := timestamppb.Now()
	for k, v := range req.GetSecrets() {
		cp := make([]byte, len(v))
		copy(cp, v)
		rec.secrets[k] = storedSecret{value: cp, setAt: now}
	}
	syncSecretNames(rec)
	sc.s.secretStores[id] = rec
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) GetStore(_ context.Context, req *secretpb.GetStoreRequest) (*machinepb.SecretStore, error) {
	sc.s.mu.RLock()
	defer sc.s.mu.RUnlock()
	rec, ok := sc.s.secretStores[normalizeID(req.GetStore())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", req.GetStore())
	}
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) ListStores(_ context.Context, req *secretpb.ListStoresRequest) (*secretpb.ListStoresAnswer, error) {
	sc.s.mu.RLock()
	defer sc.s.mu.RUnlock()
	var out []*machinepb.SecretStore
	for _, rec := range sc.s.secretStores {
		st := rec.store
		if !matchesFilter(st.GetName(), st.GetLabels(), st.GetTags(), req.GetMatching()) {
			continue
		}
		out = append(out, proto.Clone(st).(*machinepb.SecretStore))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return &secretpb.ListStoresAnswer{Stores: out}, nil
}

func (sc *secretService) UpdateStore(_ context.Context, req *secretpb.UpdateStoreRequest) (*machinepb.SecretStore, error) {
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	rec, ok := sc.s.secretStores[normalizeID(req.GetStore())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", req.GetStore())
	}
	applyDescribed(&rec.store.Name, &rec.store.Labels, &rec.store.Tags, req.GetDescribed())
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) Set(_ context.Context, req *secretpb.SetRequest) (*machinepb.SecretStore, error) {
	if req.GetSecret() == nil || req.GetSecret().GetStore() == "" || req.GetSecret().GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "secret ref store and name are required")
	}
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	rec, ok := sc.s.secretStores[normalizeID(req.GetSecret().GetStore())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", req.GetSecret().GetStore())
	}
	cp := make([]byte, len(req.GetValue()))
	copy(cp, req.GetValue())
	rec.secrets[req.GetSecret().GetName()] = storedSecret{value: cp, setAt: timestamppb.Now()}
	syncSecretNames(rec)
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) SetAll(_ context.Context, req *secretpb.SetAllRequest) (*machinepb.SecretStore, error) {
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	rec, ok := sc.s.secretStores[normalizeID(req.GetStore())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", req.GetStore())
	}
	now := timestamppb.Now()
	for k, v := range req.GetSecrets() {
		cp := make([]byte, len(v))
		copy(cp, v)
		rec.secrets[k] = storedSecret{value: cp, setAt: now}
	}
	syncSecretNames(rec)
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) Remove(_ context.Context, req *secretpb.RemoveRequest) (*machinepb.SecretStore, error) {
	if req.GetSecret() == nil {
		return nil, status.Error(codes.InvalidArgument, "secret ref is required")
	}
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	rec, ok := sc.s.secretStores[normalizeID(req.GetSecret().GetStore())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", req.GetSecret().GetStore())
	}
	delete(rec.secrets, req.GetSecret().GetName())
	syncSecretNames(rec)
	return proto.Clone(rec.store).(*machinepb.SecretStore), nil
}

func (sc *secretService) RemoveStore(_ context.Context, req *secretpb.RemoveStoreRequest) (*secretpb.RemoveStoreAnswer, error) {
	sc.s.mu.Lock()
	defer sc.s.mu.Unlock()
	id := normalizeID(req.GetStore())
	if _, ok := sc.s.secretStores[id]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", id)
	}
	delete(sc.s.secretStores, id)
	return &secretpb.RemoveStoreAnswer{Removed: id}, nil
}

// Get returns write-only metadata (never the secret value).
func (sc *secretService) Get(_ context.Context, req *secretpb.GetRequest) (*secretpb.SecretSeen, error) {
	if req.GetSecret() == nil {
		return nil, status.Error(codes.InvalidArgument, "secret ref is required")
	}
	sc.s.mu.RLock()
	defer sc.s.mu.RUnlock()
	storeID := normalizeID(req.GetSecret().GetStore())
	name := req.GetSecret().GetName()
	rec, ok := sc.s.secretStores[storeID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", storeID)
	}
	sec, ok := rec.secrets[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such secret %q in store %q", name, storeID)
	}
	return &secretpb.SecretSeen{
		Store: storeID,
		Name:  name,
		Set:   sec.setAt,
	}, nil
}

// List returns write-only metadata for every secret in the store.
func (sc *secretService) List(_ context.Context, req *secretpb.ListRequest) (*secretpb.ListAnswer, error) {
	sc.s.mu.RLock()
	defer sc.s.mu.RUnlock()
	storeID := normalizeID(req.GetStore())
	rec, ok := sc.s.secretStores[storeID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such store %q", storeID)
	}
	out := make([]*secretpb.SecretSeen, 0, len(rec.secrets))
	for name, sec := range rec.secrets {
		out = append(out, &secretpb.SecretSeen{
			Store: storeID,
			Name:  name,
			Set:   sec.setAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return &secretpb.ListAnswer{Secrets: out}, nil
}

func syncSecretNames(rec *secretStoreRecord) {
	names := make([]string, 0, len(rec.secrets))
	for k := range rec.secrets {
		names = append(names, k)
	}
	sort.Strings(names)
	rec.store.Secrets = names
}

type hostedService struct {
	clusterpb.UnimplementedHostedServer
	s *Server
}

func (h *hostedService) WhoIs(_ context.Context, req *clusterpb.WhoIsRequest) (*clusterpb.Placed, error) {
	addr := normalizeID(req.GetAddress())
	if addr == "" {
		return nil, status.Error(codes.InvalidArgument, "address is required")
	}
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	for _, mc := range h.s.machines {
		for _, dev := range mc.GetShape().GetDevices() {
			if n := dev.GetNet(); n != nil && n.GetAddress() == addr {
				return proto.Clone(mc).(*clusterpb.Placed), nil
			}
		}
	}
	st, err := status.Newf(codes.NotFound, "no caller with address %q", addr).WithDetails(&clusterpb.NoSuchCaller{Address: addr})
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "no caller with address %q", addr)
	}
	return nil, st.Err()
}

func (h *hostedService) Call(stream clusterpb.Hosted_CallServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil || start.GetMachine() == "" || start.GetService() == "" {
		return status.Error(codes.InvalidArgument, "first HostedCallRequest must be HostedCallStart")
	}
	var payload bytes.Buffer
	for {
		msg, recvErr := stream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			return recvErr
		}
		if ch := msg.GetChunk(); ch != nil {
			payload.Write(ch.GetBytes())
		}
	}

	h.s.mu.RLock()
	mc, ok := h.s.machines[normalizeID(start.GetMachine())]
	handler := h.s.guestCallHandler
	var cloned *clusterpb.Placed
	if ok {
		cloned = proto.Clone(mc).(*clusterpb.Placed)
	}
	h.s.mu.RUnlock()
	if !ok {
		st, stErr := status.Newf(codes.NotFound, "no such caller machine %q", start.GetMachine()).WithDetails(&clusterpb.NoSuchCaller{Address: start.GetMachine()})
		if stErr != nil {
			return status.Errorf(codes.NotFound, "no such caller machine %q", start.GetMachine())
		}
		return st.Err()
	}

	var resp []byte
	if handler != nil {
		resp, err = handler(stream.Context(), cloned, start.GetService(), start.GetMethod(), payload.Bytes())
		if err != nil {
			return err
		}
	}
	return stream.Send(&clusterpb.HostedChunk{Bytes: resp})
}
