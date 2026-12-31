// Package guestservice implements Virtax's GuestService gRPC protocol
// (virtax.init.Guest) over a Unix domain socket to handle pod metadata
// injection, safe before-capture quiescing, and zero-collision clone identity
// resets on after-start-from-point.
package guestservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	initpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/init"
	"github.com/Arag0n1421/vx-k8s/internal/annotations"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultSocketPath is the standard Virtax guest service socket location.
	DefaultSocketPath = "/run/virtax/services/vx-k8s-guest.sock"
	// DefaultStateDir holds atomically written Downward API metadata and markers.
	DefaultStateDir = "/run/vx-k8s"
	// DefaultSocketPerm grants owner+group read/write (for virtax-init) with
	// zero world permissions. Operators can pass 0o600 for strict single-UID use.
	DefaultSocketPerm os.FileMode = 0o660
	// DefaultBeforeCaptureDeadline stays safely inside virtax-init's 5s hook timeout.
	DefaultBeforeCaptureDeadline = 3 * time.Second
	// MaxBeforeCaptureDeadline preserves >=1s headroom for JSON marshaling,
	// atomic write + fsync + dir fsync, and gRPC reply inside virtax-init's 5s limit.
	MaxBeforeCaptureDeadline = 4 * time.Second
	maxGRPCRecvMsgBytes      = 1 << 20 // 1 MiB
	maxHookOutputBytes       = 4 << 10 // 4 KiB
	maxPIDFileBytes          = 64
)

// DefaultK3SResetPaths lists k3s-agent client certificates, serving certs, and
// node password files removed on after-start-from-point when the opt-in
// k3s-clone-reset preset is enabled so cloned workers re-join cleanly.
var DefaultK3SResetPaths = []string{
	"/var/lib/rancher/k3s/agent/client-kubelet.crt",
	"/var/lib/rancher/k3s/agent/client-kubelet.key",
	"/var/lib/rancher/k3s/agent/client-k3s-controller.crt",
	"/var/lib/rancher/k3s/agent/client-k3s-controller.key",
	"/etc/rancher/node/password",
	"/var/lib/rancher/k3s/agent/serving-kubelet.crt",
	"/var/lib/rancher/k3s/agent/serving-kubelet.key",
}

// DefaultResetAllowedPrefixes strictly confines ResetPaths to k3s agent state
// directories unless overridden (e.g., for isolated unit tests).
var DefaultResetAllowedPrefixes = []string{
	"/var/lib/rancher/k3s/agent/",
	"/etc/rancher/node/",
}

// Config configures a GuestService server.
type Config struct {
	SocketPath            string
	SocketPerm            os.FileMode // defaults to 0o660; world bits (0o007) forbidden
	StateDir              string
	RuntimeDir            string   // optional dir scanned for stale *.pid lockfiles on clone
	MachineIDPath         string   // defaults to <StateDir>/machine-id
	SystemMachineIDPath   string   // optional opt-in atomic update path (e.g. /etc/machine-id)
	ResetPaths            []string // optional regular files removed on after-start-from-point
	ResetAllowedPrefixes  []string // allowlisted dir prefixes confining ResetPaths
	ReloadPIDFile         string   // optional regular PID file signaled with SIGHUP after clone reset
	UniqueHostnameOnClone bool
	BeforeCaptureDeadline time.Duration
	BeforeCaptureHook     string // optional absolute path to executable (no shell interpolation)
	OnBeforeCapture       func(ctx context.Context) error
	OnAfterWake           func(ctx context.Context) error
	SyncFn                func() error
	SignalFn              func(pid int) error // defaults to sendSIGHUP
	RandReader            io.Reader           // defaults to crypto/rand.Reader
	Logger                *slog.Logger
	Now                   func() time.Time
}

// SidecarSpec describes a secondary container in a multi-container pod
// running inside the same Virtax microVM.
type SidecarSpec struct {
	Name       string            `json:"name"`
	Image      string            `json:"image"`
	Command    []string          `json:"command,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	WorkingDir string            `json:"workingDir,omitempty"`
}

// PodMetadata is written atomically to <StateDir>/pod.json on Configure.
type PodMetadata struct {
	MachineID    string            `json:"machineId"`
	PodNamespace string            `json:"podNamespace,omitempty"`
	PodName      string            `json:"podName,omitempty"`
	PodUID       string            `json:"podUid,omitempty"`
	PodIP        string            `json:"podIp,omitempty"`
	Hostname     string            `json:"hostname"`
	NodeName     string            `json:"nodeName,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Annotations  map[string]string `json:"annotations,omitempty"`
	Sidecars     []SidecarSpec     `json:"sidecars,omitempty"`
	ConfiguredAt string            `json:"configuredAt"`
	Reason       string            `json:"reason"`
}

// IdentityState records the current guest identity after boot or clone reset.
type IdentityState struct {
	MachineID  string `json:"machineId"`
	Hostname   string `json:"hostname"`
	CloneCount int64  `json:"cloneCount"`
	ResetAt    string `json:"resetAt"`
}

// WakeState records wake-from-hibernation timestamps and clock-resync status.
type WakeState struct {
	WakeCount          int64  `json:"wakeCount"`
	LastWakeAt         string `json:"lastWakeAt"`
	ClockResyncChecked bool   `json:"clockResyncChecked"`
}

// Server serves virtax.init.Guest over a Unix domain socket.
type Server struct {
	initpb.UnimplementedGuestServer

	cfg              Config
	grpcSrv          *grpc.Server
	lis              net.Listener
	wg               sync.WaitGroup
	stopped          atomic.Bool
	applyHostnameFn  func(string) error
	refreshEntropyFn func([]byte) error
	signalFn         func(int) error

	mu              sync.Mutex
	fileMu          sync.Mutex // serializes multi-file commits so state never tears
	baseHostname    string
	currentMachine  string
	currentHostname string
	checkpointSeq   int64
	cloneCount      int64
	wakeCount       int64
}

// New creates a GuestService server without starting the socket listener.
func New(cfg Config) (*Server, error) {
	if strings.TrimSpace(cfg.SocketPath) == "" {
		cfg.SocketPath = DefaultSocketPath
	}
	if strings.TrimSpace(cfg.StateDir) == "" {
		cfg.StateDir = DefaultStateDir
	}
	if strings.TrimSpace(cfg.MachineIDPath) == "" {
		cfg.MachineIDPath = filepath.Join(cfg.StateDir, "machine-id")
	}
	if cfg.BeforeCaptureDeadline <= 0 || cfg.BeforeCaptureDeadline > MaxBeforeCaptureDeadline {
		cfg.BeforeCaptureDeadline = DefaultBeforeCaptureDeadline
	}
	if cfg.SocketPerm == 0 {
		cfg.SocketPerm = DefaultSocketPerm
	}
	if cfg.SocketPerm&0o007 != 0 || cfg.SocketPerm&0o600 != 0o600 {
		return nil, fmt.Errorf("guestservice: insecure socket permissions %#o (require owner rw and no world bits)", cfg.SocketPerm)
	}
	if strings.TrimSpace(cfg.BeforeCaptureHook) != "" {
		cleanHook, err := ValidateHookExecutable(cfg.BeforeCaptureHook)
		if err != nil {
			return nil, fmt.Errorf("guestservice: invalid before-capture hook: %w", err)
		}
		cfg.BeforeCaptureHook = cleanHook
	}
	if strings.TrimSpace(cfg.SystemMachineIDPath) != "" {
		cleanMID, err := validateCleanAbsolutePath(cfg.SystemMachineIDPath)
		if err != nil {
			return nil, fmt.Errorf("guestservice: invalid system machine-id path: %w", err)
		}
		cfg.SystemMachineIDPath = cleanMID
	}
	if strings.TrimSpace(cfg.ReloadPIDFile) != "" {
		cleanPID, err := validateCleanAbsolutePath(cfg.ReloadPIDFile)
		if err != nil {
			return nil, fmt.Errorf("guestservice: invalid reload pid file: %w", err)
		}
		cfg.ReloadPIDFile = cleanPID
	}
	if len(cfg.ResetPaths) > 0 {
		prefixes := cfg.ResetAllowedPrefixes
		if len(prefixes) == 0 {
			prefixes = DefaultResetAllowedPrefixes
		}
		normPrefixes, err := normalizeAllowedPrefixes(prefixes)
		if err != nil {
			return nil, fmt.Errorf("guestservice: invalid reset allowed prefixes: %w", err)
		}
		cleanPaths := make([]string, 0, len(cfg.ResetPaths))
		for _, raw := range cfg.ResetPaths {
			clean, _, err := validateResetPath(raw, normPrefixes)
			if err != nil {
				return nil, fmt.Errorf("guestservice: invalid reset path %q: %w", raw, err)
			}
			cleanPaths = append(cleanPaths, clean)
		}
		cfg.ResetAllowedPrefixes = normPrefixes
		cfg.ResetPaths = cleanPaths
	}
	if cfg.RandReader == nil {
		cfg.RandReader = rand.Reader
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	if err := os.MkdirAll(cfg.StateDir, 0o750); err != nil {
		return nil, fmt.Errorf("guestservice: create state dir %q: %w", cfg.StateDir, err)
	}
	if cfg.RuntimeDir != "" {
		if err := os.MkdirAll(cfg.RuntimeDir, 0o750); err != nil {
			return nil, fmt.Errorf("guestservice: create runtime dir %q: %w", cfg.RuntimeDir, err)
		}
	}

	sigFn := cfg.SignalFn
	if sigFn == nil {
		sigFn = sendSIGHUP
	}
	s := &Server{
		cfg:              cfg,
		grpcSrv:          grpc.NewServer(grpc.MaxRecvMsgSize(maxGRPCRecvMsgBytes)),
		applyHostnameFn:  applyHostname,
		refreshEntropyFn: refreshKernelEntropy,
		signalFn:         sigFn,
	}
	initpb.RegisterGuestServer(s.grpcSrv, s)
	return s, nil
}

// Start binds the Unix socket (safely removing any stale socket file) and
// begins serving gRPC requests in a background goroutine.
func (s *Server) Start() error {
	sockDir := filepath.Dir(s.cfg.SocketPath)
	if err := os.MkdirAll(sockDir, 0o750); err != nil {
		return fmt.Errorf("guestservice: create socket dir %q: %w", sockDir, err)
	}
	if err := removeStaleSocket(s.cfg.SocketPath); err != nil {
		return err
	}
	lis, err := net.Listen("unix", s.cfg.SocketPath)
	if err != nil {
		return fmt.Errorf("guestservice: listen unix %q: %w", s.cfg.SocketPath, err)
	}
	if err := os.Chmod(s.cfg.SocketPath, s.cfg.SocketPerm); err != nil {
		_ = lis.Close()
		return fmt.Errorf("guestservice: chmod socket %q: %w", s.cfg.SocketPath, err)
	}
	s.lis = lis
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.grpcSrv.Serve(lis); err != nil && !s.stopped.Load() {
			s.cfg.Logger.Error("guestservice gRPC serve exited", slog.Any("error", err))
		}
	}()
	return nil
}

// GracefulStop stops accepting RPCs, drains in-flight requests, removes the
// socket file, and waits for the serve goroutine to exit.
func (s *Server) GracefulStop() {
	if !s.stopped.CompareAndSwap(false, true) {
		return
	}
	s.grpcSrv.GracefulStop()
	if s.lis != nil {
		_ = s.lis.Close()
	}
	_ = os.Remove(s.cfg.SocketPath)
	s.wg.Wait()
}

// Configure atomically writes pod hostname, /etc/hosts snippet, and Downward
// API metadata JSON into StateDir.
func (s *Server) Configure(_ context.Context, req *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	if req == nil || strings.TrimSpace(req.GetMachine()) == "" {
		return nil, status.Error(codes.InvalidArgument, "machine identifier is required")
	}

	var meta PodMetadata
	if raw := strings.TrimSpace(req.GetConfig()); raw != "" {
		if len(raw) > 64*1024 {
			return nil, status.Error(codes.InvalidArgument, "config payload exceeds 64 KiB limit")
		}
		if err := json.Unmarshal([]byte(raw), &meta); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid config JSON: %v", err)
		}
	}

	hostname := strings.TrimSpace(meta.Hostname)
	if hostname == "" {
		if meta.PodName != "" {
			hostname = meta.PodName
		} else {
			hostname = sanitizeHostname(req.GetMachine())
		}
	}
	if err := annotations.ValidateHostname(hostname); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid hostname %q: %v", hostname, err)
	}
	if meta.PodIP != "" && net.ParseIP(meta.PodIP) == nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid podIp %q", meta.PodIP)
	}

	now := s.cfg.Now().UTC().Format(time.RFC3339Nano)
	meta.MachineID = req.GetMachine()
	meta.Hostname = hostname
	meta.ConfiguredAt = now
	meta.Reason = req.GetWhy().String()

	jsonBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal pod metadata: %v", err)
	}
	jsonBytes = append(jsonBytes, '\n')

	hostsLine := fmt.Sprintf("127.0.0.1 localhost %s\n", hostname)
	if meta.PodIP != "" {
		hostsLine += fmt.Sprintf("%s %s\n", meta.PodIP, hostname)
	}

	s.fileMu.Lock()
	defer s.fileMu.Unlock()

	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "pod.json"), jsonBytes, 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write pod.json: %v", err)
	}
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "hostname"), []byte(hostname+"\n"), 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write hostname: %v", err)
	}
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "hosts.snippet"), []byte(hostsLine), 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write hosts.snippet: %v", err)
	}

	// Ensure a machine-id exists on initial configure without overwriting an
	// already-reset identity or following a planted symlink.
	info, statErr := os.Lstat(s.cfg.MachineIDPath)
	if statErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "refusing to use symlink machine-id path %q", s.cfg.MachineIDPath)
	}
	if errors.Is(statErr, os.ErrNotExist) {
		mid, genErr := generateMachineID(s.cfg.RandReader)
		if genErr != nil {
			return nil, status.Errorf(codes.Internal, "generate machine-id: %v", genErr)
		}
		if err := atomicWriteFile(s.cfg.MachineIDPath, []byte(mid+"\n"), 0o640); err != nil {
			return nil, status.Errorf(codes.Internal, "write machine-id: %v", err)
		}
	} else if statErr != nil {
		return nil, status.Errorf(codes.Internal, "stat machine-id: %v", statErr)
	}

	s.mu.Lock()
	if s.baseHostname == "" {
		s.baseHostname = hostname
	}
	s.currentMachine = req.GetMachine()
	s.currentHostname = hostname
	s.mu.Unlock()

	return &initpb.ConfigureAnswer{Configured: true}, nil
}

// Hook handles Virtax's three guest lifecycle moments.
func (s *Server) Hook(ctx context.Context, req *initpb.HookRequest) (*initpb.HookAnswer, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "hook request is required")
	}
	switch req.GetMoment() {
	case initpb.Hook_HOOK_BEFORE_CAPTURE:
		return s.handleBeforeCapture(ctx)
	case initpb.Hook_HOOK_AFTER_START_FROM_POINT:
		return s.handleAfterStartFromPoint()
	case initpb.Hook_HOOK_AFTER_WAKE:
		return s.handleAfterWake(ctx)
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported hook moment %v", req.GetMoment())
	}
}

func (s *Server) handleBeforeCapture(ctx context.Context) (*initpb.HookAnswer, error) {
	// Strict internal deadline well inside virtax-init's 5s timeout.
	hookCtx, cancel := context.WithTimeout(ctx, s.cfg.BeforeCaptureDeadline)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		if s.cfg.BeforeCaptureHook != "" {
			if err := ExecBeforeCaptureHook(hookCtx, s.cfg.BeforeCaptureHook); err != nil {
				done <- err
				return
			}
		}
		if s.cfg.OnBeforeCapture != nil {
			if err := s.cfg.OnBeforeCapture(hookCtx); err != nil {
				done <- err
				return
			}
		}
		if s.cfg.SyncFn != nil {
			if err := s.cfg.SyncFn(); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			return nil, status.Errorf(codes.Internal, "before-capture callback failed: %v", err)
		}
	case <-hookCtx.Done():
		return nil, status.Errorf(codes.DeadlineExceeded, "before-capture hook exceeded internal deadline %s", s.cfg.BeforeCaptureDeadline)
	}

	if err := hookCtx.Err(); err != nil {
		return nil, status.Errorf(codes.DeadlineExceeded, "before-capture hook exceeded internal deadline %s", s.cfg.BeforeCaptureDeadline)
	}

	s.mu.Lock()
	s.checkpointSeq++
	seq := s.checkpointSeq
	s.mu.Unlock()

	marker := map[string]any{
		"sequence":   seq,
		"capturedAt": s.cfg.Now().UTC().Format(time.RFC3339Nano),
		"status":     "quiesced",
	}
	payload, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal checkpoint marker: %v", err)
	}
	payload = append(payload, '\n')
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "checkpoint.json"), payload, 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write checkpoint marker: %v", err)
	}
	return &initpb.HookAnswer{Done: true}, nil
}

func (s *Server) handleAfterStartFromPoint() (*initpb.HookAnswer, error) {
	mid, err := generateMachineID(s.cfg.RandReader)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate fresh machine-id: %v", err)
	}
	var seed [32]byte
	if _, err := io.ReadFull(s.cfg.RandReader, seed[:]); err != nil {
		return nil, status.Errorf(codes.Internal, "generate entropy seed: %v", err)
	}

	s.fileMu.Lock()
	defer s.fileMu.Unlock()

	if err := atomicWriteFile(s.cfg.MachineIDPath, []byte(mid+"\n"), 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write fresh machine-id: %v", err)
	}
	if s.cfg.SystemMachineIDPath != "" {
		// Opt-in atomic update of system machine-id (e.g. /etc/machine-id)
		// keeping atomicWriteFile's no-symlink and no-world-bit guarantees.
		if err := atomicWriteFile(s.cfg.SystemMachineIDPath, []byte(mid+"\n"), 0o640); err != nil {
			return nil, status.Errorf(codes.Internal, "write system machine-id: %v", err)
		}
	}
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "entropy-seed"), seed[:], 0o600); err != nil {
		return nil, status.Errorf(codes.Internal, "write entropy seed: %v", err)
	}
	if err := s.refreshEntropyFn(seed[:]); err != nil {
		if isUnprivilegedOrUnsupported(err) || errors.Is(err, os.ErrNotExist) {
			s.cfg.Logger.Warn("kernel entropy refresh degraded (unprivileged or unsupported)", slog.Any("error", err))
		} else {
			return nil, status.Errorf(codes.Internal, "refresh kernel entropy: %v", err)
		}
	}

	if len(s.cfg.ResetPaths) > 0 {
		if _, err := cleanResetPaths(s.cfg.ResetPaths, s.cfg.ResetAllowedPrefixes); err != nil {
			return nil, status.Errorf(codes.Internal, "clean reset paths: %v", err)
		}
	}

	if s.cfg.RuntimeDir != "" {
		if _, err := cleanStalePIDFiles(s.cfg.RuntimeDir); err != nil {
			return nil, status.Errorf(codes.Internal, "clean stale pid files: %v", err)
		}
	}

	s.mu.Lock()
	s.cloneCount++
	count := s.cloneCount
	base := s.baseHostname
	if base == "" {
		base = s.currentHostname
	}
	if base == "" && s.cfg.UniqueHostnameOnClone {
		base = "virtax-pod"
	}
	hostname := base
	if s.cfg.UniqueHostnameOnClone && hostname != "" {
		suffix := "-" + mid[:8]
		if len(hostname)+len(suffix) > 63 {
			hostname = strings.TrimRight(hostname[:63-len(suffix)], "-.")
		}
		hostname += suffix
	}
	s.currentHostname = hostname
	s.mu.Unlock()

	if hostname != "" {
		if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "hostname"), []byte(hostname+"\n"), 0o640); err != nil {
			return nil, status.Errorf(codes.Internal, "update hostname after clone: %v", err)
		}
		hostsLine := fmt.Sprintf("127.0.0.1 localhost %s\n", hostname)
		if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "hosts.snippet"), []byte(hostsLine), 0o640); err != nil {
			return nil, status.Errorf(codes.Internal, "update hosts.snippet after clone: %v", err)
		}
		if err := s.applyHostnameFn(hostname); err != nil {
			if isUnprivilegedOrUnsupported(err) {
				s.cfg.Logger.Warn("sethostname skipped (unprivileged or read-only)", slog.String("hostname", hostname), slog.Any("error", err))
			} else {
				return nil, status.Errorf(codes.Internal, "apply hostname %q: %v", hostname, err)
			}
		}
	}

	identity := IdentityState{
		MachineID:  mid,
		Hostname:   hostname,
		CloneCount: count,
		ResetAt:    s.cfg.Now().UTC().Format(time.RFC3339Nano),
	}
	payload, err := json.MarshalIndent(identity, "", "  ")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal identity.json: %v", err)
	}
	payload = append(payload, '\n')
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "identity.json"), payload, 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write identity.json: %v", err)
	}

	if s.cfg.ReloadPIDFile != "" {
		if err := reloadWorkload(s.cfg.ReloadPIDFile, s.signalFn, s.cfg.Logger); err != nil {
			return nil, status.Errorf(codes.Internal, "reload workload: %v", err)
		}
	}
	return &initpb.HookAnswer{Done: true}, nil
}

func (s *Server) handleAfterWake(ctx context.Context) (*initpb.HookAnswer, error) {
	if s.cfg.OnAfterWake != nil {
		if err := s.cfg.OnAfterWake(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "after-wake callback failed: %v", err)
		}
	}
	s.mu.Lock()
	s.wakeCount++
	count := s.wakeCount
	s.mu.Unlock()

	wake := WakeState{
		WakeCount:          count,
		LastWakeAt:         s.cfg.Now().UTC().Format(time.RFC3339Nano),
		ClockResyncChecked: true,
	}
	payload, err := json.MarshalIndent(wake, "", "  ")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal wake.json: %v", err)
	}
	payload = append(payload, '\n')
	if err := atomicWriteFile(filepath.Join(s.cfg.StateDir, "wake.json"), payload, 0o640); err != nil {
		return nil, status.Errorf(codes.Internal, "write wake.json: %v", err)
	}
	return &initpb.HookAnswer{Done: true}, nil
}

func generateMachineID(r io.Reader) (string, error) {
	if r == nil {
		r = rand.Reader
	}
	var raw [16]byte
	if _, err := io.ReadFull(r, raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func sanitizeHostname(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, "_", "-")
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.' {
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-.")
	if out == "" {
		return "virtax-pod"
	}
	if len(out) > 63 {
		out = strings.TrimRight(out[:63], "-.")
	}
	return out
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("guestservice: stat socket %q: %w", path, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("guestservice: refusing to remove non-socket file %q (mode %s)", path, info.Mode())
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("guestservice: remove stale socket %q: %w", path, err)
	}
	return nil
}

func cleanStalePIDFiles(dir string) (int, error) {
	cleanDir := filepath.Clean(dir)
	entries, err := os.ReadDir(cleanDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	for _, ent := range entries {
		name := ent.Name()
		if name == "." || name == ".." || filepath.Base(name) != name || strings.ContainsAny(name, `/\`) {
			continue
		}
		if ent.IsDir() || ent.Type()&fs.ModeSymlink != 0 {
			continue
		}
		if !strings.HasSuffix(name, ".pid") {
			continue
		}
		target := filepath.Join(cleanDir, name)
		if filepath.Dir(target) != cleanDir {
			continue
		}
		info, lErr := os.Lstat(target)
		if lErr != nil {
			if errors.Is(lErr, os.ErrNotExist) {
				continue
			}
			return removed, lErr
		}
		// Only remove regular files directly inside cleanDir (defends against
		// TOCTOU symlink swaps or special device/socket files named *.pid).
		if !info.Mode().IsRegular() {
			continue
		}
		if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

func validateCleanAbsolutePath(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("path must not be empty")
	}
	if strings.Contains(raw, "..") {
		return "", fmt.Errorf("path %q must not contain traversal (..)", raw)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return "", fmt.Errorf("path %q contains control characters", raw)
		}
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("path %q must be absolute", raw)
	}
	clean := filepath.Clean(raw)
	if clean != raw {
		return "", fmt.Errorf("path %q must be normalized (clean: %q)", raw, clean)
	}
	if clean == string(filepath.Separator) {
		return "", errors.New("path must not be root directory")
	}
	return clean, nil
}

func normalizeAllowedPrefixes(prefixes []string) ([]string, error) {
	out := make([]string, 0, len(prefixes))
	for _, raw := range prefixes {
		clean, err := validateCleanAbsolutePath(strings.TrimSuffix(raw, string(filepath.Separator)))
		if err != nil {
			return nil, fmt.Errorf("prefix %q: %w", raw, err)
		}
		out = append(out, clean+string(filepath.Separator))
	}
	if len(out) == 0 {
		return nil, errors.New("at least one allowed prefix is required")
	}
	return out, nil
}

func validateResetPath(raw string, allowedPrefixes []string) (string, string, error) {
	clean, err := validateCleanAbsolutePath(raw)
	if err != nil {
		return "", "", err
	}
	for _, prefix := range allowedPrefixes {
		if strings.HasPrefix(clean, prefix) && len(clean) > len(prefix) {
			return clean, prefix, nil
		}
	}
	return "", "", fmt.Errorf("path %q is outside allowlisted prefixes %v", clean, allowedPrefixes)
}

func cleanResetPaths(paths, allowedPrefixes []string) (int, error) {
	normPrefixes, err := normalizeAllowedPrefixes(allowedPrefixes)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, raw := range paths {
		clean, prefix, vErr := validateResetPath(raw, normPrefixes)
		if vErr != nil {
			return removed, vErr
		}
		// Walk every component beneath the allowlisted prefix to refuse
		// symlinked subdirectories and symlink targets without rejecting OS
		// root symlinks such as /var -> /private/var on macOS.
		rel := strings.TrimPrefix(clean, prefix)
		parts := strings.Split(rel, string(filepath.Separator))
		cur := strings.TrimSuffix(prefix, string(filepath.Separator))
		missing := false
		for i, part := range parts {
			cur = filepath.Join(cur, part)
			info, lErr := os.Lstat(cur)
			if lErr != nil {
				if errors.Is(lErr, os.ErrNotExist) {
					missing = true
					break
				}
				return removed, fmt.Errorf("stat reset path %q: %w", cur, lErr)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return removed, fmt.Errorf("refusing symlink component %q in reset path %q", cur, clean)
			}
			if i == len(parts)-1 && !info.Mode().IsRegular() {
				return removed, fmt.Errorf("refusing non-regular reset path %q (mode %s)", clean, info.Mode())
			}
		}
		if missing {
			continue
		}
		if err := os.Remove(clean); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("remove reset path %q: %w", clean, err)
		}
		removed++
	}
	return removed, nil
}

func reloadWorkload(pidFile string, signalFn func(int) error, logger *slog.Logger) error {
	clean, err := validateCleanAbsolutePath(pidFile)
	if err != nil {
		return err
	}
	info, err := os.Lstat(clean)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat pid file %q: %w", clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink pid file %q", clean)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing non-regular pid file %q (mode %s)", clean, info.Mode())
	}
	if info.Size() == 0 || info.Size() > maxPIDFileBytes {
		return fmt.Errorf("pid file %q has invalid size %d", clean, info.Size())
	}
	f, err := os.OpenFile(clean, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open pid file %q: %w", clean, err)
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxPIDFileBytes+1))
	if err != nil {
		return fmt.Errorf("read pid file %q: %w", clean, err)
	}
	if len(data) > maxPIDFileBytes {
		return fmt.Errorf("pid file %q exceeds %d bytes", clean, maxPIDFileBytes)
	}
	pidStr := strings.TrimSpace(string(data))
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 1 {
		return fmt.Errorf("invalid pid %q in %q (must be integer > 1)", pidStr, clean)
	}
	if err := signalFn(pid); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			logger.Warn("reload pid no longer running", slog.Int("pid", pid), slog.String("pid_file", clean))
			return nil
		}
		return fmt.Errorf("send SIGHUP to pid %d: %w", pid, err)
	}
	return nil
}

// atomicWriteFile writes data via temp file in the same directory + chmod +
// fsync(file) + symlink check + rename + fsync(dir) so crashes or checkpoints
// never observe torn or undurable files. World permissions (0o007) are refused.
func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	if perm&0o007 != 0 {
		return fmt.Errorf("guestservice: refusing world-accessible permission %#o on %q", perm, path)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	if info, lErr := os.Lstat(path); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("guestservice: refusing to overwrite symlink %q", path)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return syncDir(dir)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

const forbiddenHookChars = ";|&$`()<>'\"\\*?[]{}!~\r\n\t "

// ValidateHookExecutable enforces strict safety rules for pre-freeze hook
// executables: absolute clean path, no traversal/shell metacharacters, not a
// symlink, regular file, executable bit set, and not world-writable.
func ValidateHookExecutable(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("hook path must not be empty")
	}
	if strings.ContainsAny(raw, forbiddenHookChars) || strings.Contains(raw, "..") {
		return "", errors.New("hook path contains forbidden shell, whitespace, or traversal characters")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return "", errors.New("hook path contains control characters")
		}
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("hook path %q must be absolute", raw)
	}
	clean := filepath.Clean(raw)
	if clean != raw {
		return "", fmt.Errorf("hook path %q must be normalized (clean: %q)", raw, clean)
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return "", fmt.Errorf("stat hook %q: %w", clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("hook path %q must not be a symlink", clean)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("hook path %q must be a regular file", clean)
	}
	if info.Mode()&0o002 != 0 {
		return "", fmt.Errorf("hook path %q must not be world-writable", clean)
	}
	if info.Mode()&0o111 == 0 {
		return "", fmt.Errorf("hook path %q is not executable", clean)
	}
	return clean, nil
}

// ExecBeforeCaptureHook re-validates hookPath (defending against TOCTOU swaps)
// and invokes it directly via exec.CommandContext with no shell interpolation
// and a minimal sanitized environment.
func ExecBeforeCaptureHook(ctx context.Context, hookPath string) error {
	clean, err := ValidateHookExecutable(hookPath)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, clean)
	cmd.Env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
	cmd.WaitDelay = 250 * time.Millisecond
	var stderr boundedBuffer
	cmd.Stdout = io.Discard
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return fmt.Errorf("hook %q failed: %w: %s", clean, err, msg)
		}
		return fmt.Errorf("hook %q failed: %w", clean, err)
	}
	return nil
}

type boundedBuffer struct {
	buf       []byte
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	rem := maxHookOutputBytes - len(b.buf)
	if rem > 0 {
		n := len(p)
		if n > rem {
			n = rem
			b.truncated = true
		}
		b.buf = append(b.buf, p[:n]...)
	} else {
		b.truncated = true
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	if b.truncated {
		return string(b.buf) + "...(truncated)"
	}
	return string(b.buf)
}
