package guestservice

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	initpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/init"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestResetPathsConfinementAndSymlinkRefusal(t *testing.T) {
	tmp := t.TempDir()
	allowed := filepath.Join(tmp, "k3s-agent")
	outside := filepath.Join(tmp, "outside")
	if err := os.MkdirAll(allowed, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o750); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Reject paths with traversal, relative paths, outside prefixes, or root prefix.
	badConfigs := []struct {
		name     string
		prefixes []string
		paths    []string
	}{
		{"relative path", []string{allowed}, []string{"client-kubelet.key"}},
		{"traversal", []string{allowed}, []string{allowed + "/../outside/secret.txt"}},
		{"outside prefix", []string{allowed}, []string{outsideFile}},
		{"root prefix forbidden", []string{"/"}, []string{outsideFile}},
		{"prefix itself", []string{allowed}, []string{allowed}},
	}
	for _, tc := range badConfigs {
		if _, err := New(Config{
			SocketPath:           filepath.Join(tmp, "bad.sock"),
			StateDir:             filepath.Join(tmp, "state"),
			ResetAllowedPrefixes: tc.prefixes,
			ResetPaths:           tc.paths,
		}); err == nil {
			t.Errorf("case %s: expected New() rejection", tc.name)
		}
	}

	// Refuse symlink target inside allowed prefix and leave outside file untouched.
	symTarget := filepath.Join(allowed, "symlink.key")
	if err := os.Symlink(outsideFile, symTarget); err != nil {
		t.Fatal(err)
	}
	if _, err := cleanResetPaths([]string{symTarget}, []string{allowed}); err == nil {
		t.Fatal("expected cleanResetPaths to refuse symlink target")
	}
	if data, err := os.ReadFile(outsideFile); err != nil || string(data) != "untouched" {
		t.Fatalf("outside file mutated: data=%q err=%v", string(data), err)
	}

	// Refuse symlinked subdirectory beneath allowed prefix.
	symSub := filepath.Join(allowed, "sub")
	if err := os.Symlink(outside, symSub); err != nil {
		t.Fatal(err)
	}
	if _, err := cleanResetPaths([]string{filepath.Join(symSub, "secret.txt")}, []string{allowed}); err == nil {
		t.Fatal("expected cleanResetPaths to refuse symlinked parent directory")
	}

	// Refuse directory target.
	dirTarget := filepath.Join(allowed, "subdir")
	if err := os.MkdirAll(dirTarget, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := cleanResetPaths([]string{dirTarget}, []string{allowed}); err == nil {
		t.Fatal("expected cleanResetPaths to refuse non-regular directory target")
	}

	// Remap all 7 DefaultK3SResetPaths into temp dir and verify end-to-end hook flow.
	stateDir := filepath.Join(tmp, "state")
	var mappedPaths []string
	for _, p := range DefaultK3SResetPaths {
		mapped := filepath.Join(allowed, filepath.Base(p))
		if err := os.WriteFile(mapped, []byte("stale-cert-or-password"), 0o600); err != nil {
			t.Fatal(err)
		}
		mappedPaths = append(mappedPaths, mapped)
	}
	// Also include one absent path (must succeed cleanly).
	mappedPaths = append(mappedPaths, filepath.Join(allowed, "missing.key"))

	srv, err := New(Config{
		SocketPath:           filepath.Join(tmp, "k3s.sock"),
		StateDir:             stateDir,
		ResetAllowedPrefixes: []string{allowed},
		ResetPaths:           mappedPaths,
	})
	if err != nil {
		t.Fatalf("New k3s preset failed: %v", err)
	}
	var gotHostname string
	var gotSeedLen int
	srv.applyHostnameFn = func(h string) error {
		gotHostname = h
		return syscall.EPERM // unprivileged fallback must warn and succeed
	}
	srv.refreshEntropyFn = func(seed []byte) error {
		gotSeedLen = len(seed)
		return syscall.ENOTTY // unsupported ioctl fallback must warn and succeed
	}

	if _, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
		t.Fatalf("after-start-from-point failed: %v", err)
	}
	for _, p := range mappedPaths {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Fatalf("expected reset path %q to be deleted, stat err=%v", p, err)
		}
	}
	if gotSeedLen != 32 {
		t.Fatalf("expected 32-byte entropy seed passed to refreshKernelEntropy, got %d", gotSeedLen)
	}
	if gotHostname != "" {
		t.Fatalf("unexpected hostname when baseHostname empty and UniqueHostnameOnClone=false: %q", gotHostname)
	}
}

func TestReloadPIDFileValidationAndSIGHUPAndSystemMachineID(t *testing.T) {
	tmp := t.TempDir()
	stateDir := filepath.Join(tmp, "state")
	pidFile := filepath.Join(tmp, "workload.pid")
	sysMID := filepath.Join(tmp, "etc-machine-id")
	outside := filepath.Join(tmp, "outside.pid")
	if err := os.WriteFile(outside, []byte("4242\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var signaled []int
	srv, err := New(Config{
		SocketPath:            filepath.Join(tmp, "reload.sock"),
		StateDir:              stateDir,
		SystemMachineIDPath:   sysMID,
		ReloadPIDFile:         pidFile,
		UniqueHostnameOnClone: true,
		SignalFn: func(pid int) error {
			signaled = append(signaled, pid)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var appliedHost string
	srv.applyHostnameFn = func(h string) error {
		appliedHost = h
		return nil
	}
	srv.refreshEntropyFn = func(_ []byte) error { return nil }

	// Reject dangerous PID values and symlinks.
	for _, bad := range []string{"0\n", "-1\n", "1\n", "-42\n", "abc\n", "", strings.Repeat("9", 80)} {
		if err := os.WriteFile(pidFile, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT})
		if status.Code(err) != codes.Internal {
			t.Fatalf("pid %q: expected codes.Internal rejection, got %v", bad, err)
		}
		if len(signaled) != 0 {
			t.Fatalf("pid %q: SignalFn must NOT be called, got %v", bad, signaled)
		}
	}

	// Refuse symlink PID file.
	_ = os.Remove(pidFile)
	if err := os.Symlink(outside, pidFile); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); status.Code(err) != codes.Internal {
		t.Fatalf("expected symlink pid file rejection, got %v", err)
	}
	if len(signaled) != 0 {
		t.Fatalf("symlink pid file must NOT signal, got %v", signaled)
	}

	// Direct sendSIGHUP guard rejects PID <= 1.
	for _, pid := range []int{-10, -1, 0, 1} {
		if err := sendSIGHUP(pid); err == nil {
			t.Errorf("sendSIGHUP(%d): expected error", pid)
		}
	}

	// Valid PID > 1 triggers SIGHUP, applies hostname, and atomically updates opt-in SystemMachineIDPath.
	_ = os.Remove(pidFile)
	if err := os.WriteFile(pidFile, []byte("4242\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
		t.Fatalf("valid reload hook failed: %v", err)
	}
	if len(signaled) != 1 || signaled[0] != 4242 {
		t.Fatalf("expected SIGHUP to pid 4242, got %v", signaled)
	}
	idRaw, err := os.ReadFile(filepath.Join(stateDir, "identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	var id IdentityState
	if err := json.Unmarshal(idRaw, &id); err != nil {
		t.Fatal(err)
	}
	sysMIDRaw, err := os.ReadFile(sysMID)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(sysMIDRaw)) != id.MachineID {
		t.Fatalf("system machine-id %q != identity.json %q", strings.TrimSpace(string(sysMIDRaw)), id.MachineID)
	}
	if appliedHost != id.Hostname || !strings.HasPrefix(appliedHost, "virtax-pod-") {
		t.Fatalf("appliedHost %q != identity hostname %q", appliedHost, id.Hostname)
	}

	// ESRCH (process exited before signal) warns gracefully instead of failing hook.
	srv.signalFn = func(int) error { return syscall.ESRCH }
	if _, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_AFTER_START_FROM_POINT}); err != nil {
		t.Fatalf("ESRCH should warn gracefully, got %v", err)
	}
}
