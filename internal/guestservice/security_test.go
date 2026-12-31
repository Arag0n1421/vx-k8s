package guestservice_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	initpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/init"
	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
)

func TestSocketPermHardening(t *testing.T) {
	dir := t.TempDir()
	sock := filepath.Join(dir, "guest.sock")

	// Refuse world-accessible socket permissions.
	for _, bad := range []os.FileMode{0o666, 0o664, 0o777, 0o400} {
		if _, err := guestservice.New(guestservice.Config{
			SocketPath: sock,
			SocketPerm: bad,
			StateDir:   filepath.Join(dir, "state"),
		}); err == nil {
			t.Fatalf("expected insecure socket perm %#o to be rejected", bad)
		}
	}

	// Strict 0600 mode applied to bound Unix socket.
	srv, err := guestservice.New(guestservice.Config{
		SocketPath: sock,
		SocketPerm: 0o600,
		StateDir:   filepath.Join(dir, "state"),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.GracefulStop()

	info, err := os.Stat(sock)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket perm = %#o, want 0600", perm)
	}
}

func TestValidateAndExecBeforeCaptureHook(t *testing.T) {
	dir := t.TempDir()

	// Reject relative, traversal, shell metachar, symlink, non-exec, world-writable.
	nonExec := filepath.Join(dir, "nonexec.sh")
	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\nexit 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	worldWrite := filepath.Join(dir, "ww.sh")
	if err := os.WriteFile(worldWrite, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// os.WriteFile respects umask; force 0777 explicitly.
	if err := os.Chmod(worldWrite, 0o777); err != nil {
		t.Fatal(err)
	}
	good := filepath.Join(dir, "quiesce.sh")
	outMarker := filepath.Join(dir, "hook-env.txt")
	script := "#!/bin/sh\nprintf '%s' \"${VX_PARENT_SECRET:-UNSET}\" > " + outMarker + "\n"
	if err := os.WriteFile(good, []byte(script), 0o750); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.sh")
	if err := os.Symlink(good, link); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		path string
	}{
		{"relative", "quiesce.sh"},
		{"traversal", dir + "/../" + filepath.Base(dir) + "/quiesce.sh"},
		{"shell meta", good + ";id"},
		{"symlink", link},
		{"non-executable", nonExec},
		{"world-writable", worldWrite},
		{"directory", dir},
	}
	for _, tc := range cases {
		if _, err := guestservice.ValidateHookExecutable(tc.path); err == nil {
			t.Errorf("case %s (%q): expected rejection", tc.name, tc.path)
		}
	}

	// Execute valid hook via GuestService.Hook and confirm parent secrets are NOT inherited.
	t.Setenv("VX_PARENT_SECRET", "TOP_SECRET_SHOULD_NOT_LEAK")
	stateDir := filepath.Join(dir, "state")
	srv, err := guestservice.New(guestservice.Config{
		SocketPath:            filepath.Join(dir, "hook.sock"),
		StateDir:              stateDir,
		BeforeCaptureHook:     good,
		BeforeCaptureDeadline: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New with valid hook failed: %v", err)
	}
	if _, err := srv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_BEFORE_CAPTURE}); err != nil {
		t.Fatalf("Hook(BEFORE_CAPTURE) failed: %v", err)
	}
	envGot, err := os.ReadFile(outMarker)
	if err != nil {
		t.Fatalf("read hook marker: %v", err)
	}
	if strings.TrimSpace(string(envGot)) != "UNSET" {
		t.Fatalf("hook inherited parent secret env: %q", string(envGot))
	}

	// Verify strict deadline enforcement on hanging hook.
	slow := filepath.Join(dir, "slow.sh")
	if err := os.WriteFile(slow, []byte("#!/bin/sh\nsleep 5\n"), 0o750); err != nil {
		t.Fatal(err)
	}
	slowSrv, err := guestservice.New(guestservice.Config{
		SocketPath:            filepath.Join(dir, "slow.sock"),
		StateDir:              filepath.Join(dir, "slow-state"),
		BeforeCaptureHook:     slow,
		BeforeCaptureDeadline: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := slowSrv.Hook(context.Background(), &initpb.HookRequest{Moment: initpb.Hook_HOOK_BEFORE_CAPTURE}); err == nil {
		t.Fatal("expected deadline exceeded for hanging pre-freeze hook")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("hanging hook blocked too long: %s", elapsed)
	}
}
