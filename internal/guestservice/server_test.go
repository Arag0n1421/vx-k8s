package guestservice

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	initpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/init"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func dialUnixGuest(t *testing.T, sock string) initpb.GuestClient {
	t.Helper()
	conn, err := grpc.NewClient(
		"unix://"+sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}),
	)
	if err != nil {
		t.Fatalf("dial unix socket: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return initpb.NewGuestClient(conn)
}

func shortSocketPath(t *testing.T, name string) string {
	t.Helper()
	// macOS sockaddr_un.sun_path is limited to 104 bytes, so long $TMPDIR paths
	// (e.g. external SSD toolchain paths) exceed the kernel limit.
	dir, err := os.MkdirTemp("/tmp", "vxg-")
	if err != nil {
		t.Fatalf("create short socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, name)
}

func TestGuestServiceConfigureAndAllHooks(t *testing.T) {
	tmp := t.TempDir()
	sock := shortSocketPath(t, "guest.sock")
	stateDir := filepath.Join(tmp, "state")
	runDir := filepath.Join(tmp, "run")

	srv, err := New(Config{
		SocketPath:            sock,
		StateDir:              stateDir,
		RuntimeDir:            runDir,
		UniqueHostnameOnClone: true,
		BeforeCaptureDeadline: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.GracefulStop()

	client := dialUnixGuest(t, sock)
	ctx := context.Background()

	// Configure writes pod.json, hostname, hosts.snippet, and initial machine-id.
	cfgJSON, _ := json.Marshal(PodMetadata{
		PodNamespace: "prod",
		PodName:      "k3s-worker",
		PodIP:        "10.244.1.10",
		Hostname:     "k3s-worker",
		NodeName:     "worker-1",
	})
	ans, err := client.Configure(ctx, &initpb.ConfigureRequest{
		Machine: "mch_seed001",
		Config:  string(cfgJSON),
		Why:     initpb.Why_WHY_STARTED,
	})
	if err != nil || !ans.GetConfigured() {
		t.Fatalf("Configure failed: ans=%v err=%v", ans, err)
	}
	initialMID, err := os.ReadFile(filepath.Join(stateDir, "machine-id"))
	if err != nil || len(strings.TrimSpace(string(initialMID))) != 32 {
		t.Fatalf("invalid initial machine-id: %q err=%v", string(initialMID), err)
	}

	// Hook: before-capture writes checkpoint.json.
	if _, err := client.Hook(ctx, &initpb.HookRequest{Moment: initpb.Hook_HOOK_BEFORE_CAPTURE}); err != nil {
		t.Fatalf("before-capture hook failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "checkpoint.json")); err != nil {
		t.Fatalf("missing checkpoint.json: %v", err)
	}

	// Create stale PID file + verify after-start-from-point resets identity and removes .pid.
	stalePID := filepath.Join(runDir, "k3s-agent.pid")
	if err := os.WriteFile(stalePID, []byte("1234\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	seenIDs := map[string]bool{strings.TrimSpace(string(initialMID)): true}
	seenHosts := map[string]bool{}
	for i := 0; i < 5; i++ {
		if _, err := client.Hook(ctx, &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
			t.Fatalf("after-start-from-point #%d failed: %v", i, err)
		}
		raw, err := os.ReadFile(filepath.Join(stateDir, "identity.json"))
		if err != nil {
			t.Fatal(err)
		}
		var id IdentityState
		if err := json.Unmarshal(raw, &id); err != nil {
			t.Fatal(err)
		}
		if len(id.MachineID) != 32 || seenIDs[id.MachineID] {
			t.Fatalf("colliding or invalid machine-id: %q", id.MachineID)
		}
		if seenHosts[id.Hostname] || !strings.HasPrefix(id.Hostname, "k3s-worker-") {
			t.Fatalf("colliding or invalid clone hostname: %q", id.Hostname)
		}
		seenIDs[id.MachineID] = true
		seenHosts[id.Hostname] = true
	}
	if _, err := os.Stat(stalePID); !os.IsNotExist(err) {
		t.Fatalf("expected stale pid file to be removed, stat err=%v", err)
	}

	// Hook: after-wake records wake counter and clock-resync status.
	if _, err := client.Hook(ctx, &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_WAKE}); err != nil {
		t.Fatalf("after-wake hook failed: %v", err)
	}
	wakeRaw, err := os.ReadFile(filepath.Join(stateDir, "wake.json"))
	if err != nil {
		t.Fatal(err)
	}
	var wake WakeState
	if err := json.Unmarshal(wakeRaw, &wake); err != nil {
		t.Fatal(err)
	}
	if wake.WakeCount != 1 || !wake.ClockResyncChecked {
		t.Fatalf("unexpected wake state: %+v", wake)
	}
}

func TestGuestServiceBeforeCaptureInternalDeadline(t *testing.T) {
	tmp := t.TempDir()
	sock := shortSocketPath(t, "slow.sock")
	srv, err := New(Config{
		SocketPath:            sock,
		StateDir:              filepath.Join(tmp, "state"),
		BeforeCaptureDeadline: 60 * time.Millisecond,
		OnBeforeCapture: func(ctx context.Context) error {
			select {
			case <-time.After(500 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.GracefulStop()

	client := dialUnixGuest(t, sock)
	_, err = client.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_BEFORE_CAPTURE})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestGuestServiceRefusesRegularFileAtSocketPath(t *testing.T) {
	tmp := t.TempDir()
	notSock := filepath.Join(tmp, "regular-file")
	if err := os.WriteFile(notSock, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{
		SocketPath: notSock,
		StateDir:   filepath.Join(tmp, "state"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err == nil {
		srv.GracefulStop()
		t.Fatal("expected Start() to refuse removing a regular file")
	}
}

type failingRandReader struct{}

func (failingRandReader) Read([]byte) (int, error) {
	return 0, errors.New("entropy source failed")
}

func TestGuestServiceFailsHardOnCSPRNGFailure(t *testing.T) {
	tmp := t.TempDir()
	sock := shortSocketPath(t, "randfail.sock")
	stateDir := filepath.Join(tmp, "state")
	srv, err := New(Config{
		SocketPath: sock,
		StateDir:   stateDir,
		RandReader: failingRandReader{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.GracefulStop()

	client := dialUnixGuest(t, sock)
	_, err = client.Configure(context.Background(), &initpb.ConfigureRequest{Machine: "mch_fail"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("Configure expected codes.Internal on CSPRNG failure, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(stateDir, "machine-id")); !os.IsNotExist(statErr) {
		t.Fatalf("machine-id must NOT be created when CSPRNG fails, statErr=%v", statErr)
	}
	_, err = client.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT})
	if status.Code(err) != codes.Internal {
		t.Fatalf("after-start-from-point expected codes.Internal on CSPRNG failure, got %v", err)
	}
}

func TestGuestServiceRefusesSymlinkTargetsAndSymlinkPIDFiles(t *testing.T) {
	tmp := t.TempDir()
	sock := shortSocketPath(t, "sym.sock")
	stateDir := filepath.Join(tmp, "state")
	runDir := filepath.Join(tmp, "run")
	outside := filepath.Join(tmp, "outside.txt")
	if err := os.WriteFile(outside, []byte("precious"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stateDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(stateDir, "machine-id")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(runDir, "escape.pid")); err != nil {
		t.Fatal(err)
	}

	srv, err := New(Config{
		SocketPath: sock,
		StateDir:   stateDir,
		RuntimeDir: runDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.GracefulStop()

	client := dialUnixGuest(t, sock)
	if _, err := client.Configure(context.Background(), &initpb.ConfigureRequest{Machine: "mch_sym"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for symlink machine-id, got %v", err)
	}
	if _, err := client.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal refusing symlink overwrite, got %v", err)
	}
	// Replace symlink with real file so cleanStalePIDFiles runs cleanly and skips escape.pid.
	_ = os.Remove(filepath.Join(stateDir, "machine-id"))
	if _, err := client.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
		t.Fatalf("after-start-from-point failed: %v", err)
	}
	data, err := os.ReadFile(outside)
	if err != nil || string(data) != "precious" {
		t.Fatalf("outside file was tampered/deleted: data=%q err=%v", string(data), err)
	}
	if _, err := os.Lstat(filepath.Join(runDir, "escape.pid")); err != nil {
		t.Fatalf("symlink escape.pid should have been skipped (not unlinked), err=%v", err)
	}
}

func TestGuestServiceConcurrentCloneResetAtomicNoTear(t *testing.T) {
	tmp := t.TempDir()
	sock := shortSocketPath(t, "conc.sock")
	stateDir := filepath.Join(tmp, "state")
	srv, err := New(Config{
		SocketPath:            sock,
		StateDir:              stateDir,
		UniqueHostnameOnClone: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.GracefulStop()

	client := dialUnixGuest(t, sock)
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := client.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
				t.Errorf("concurrent clone hook failed: %v", err)
			}
		}()
	}
	wg.Wait()

	// Final machine-id on disk must match final identity.json (zero torn multi-file commit).
	midRaw, err := os.ReadFile(filepath.Join(stateDir, "machine-id"))
	if err != nil {
		t.Fatal(err)
	}
	idRaw, err := os.ReadFile(filepath.Join(stateDir, "identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	var id IdentityState
	if err := json.Unmarshal(idRaw, &id); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(midRaw)) != id.MachineID {
		t.Fatalf("torn multi-file commit: machine-id=%q vs identity.json=%q", strings.TrimSpace(string(midRaw)), id.MachineID)
	}
	if id.CloneCount != 12 || !strings.HasPrefix(id.Hostname, "virtax-pod-") {
		t.Fatalf("unexpected final identity state: %+v", id)
	}
}
