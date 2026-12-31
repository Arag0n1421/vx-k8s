package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/Arag0n1421/vx-k8s/internal/guestservice"
	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
)

var version = "v0.1.0"

func main() {
	var (
		socketPath            = flag.String("socket", guestservice.DefaultSocketPath, "Unix domain socket path for virtax.init.Guest")
		socketMode            = flag.String("socket-mode", "0660", "Octal Unix socket permissions (0660 default for virtax-init group; 0600 strict single-UID; world bits forbidden)")
		stateDir              = flag.String("state-dir", guestservice.DefaultStateDir, "Directory for pod.json, hostname, hosts.snippet, and lifecycle markers")
		runtimeDir            = flag.String("runtime-dir", "/run", "Runtime directory scanned for stale *.pid files on clone reset")
		machineIDPath         = flag.String("machine-id-path", "", "Path to machine-id file (defaults to <state-dir>/machine-id)")
		systemMachineIDPath   = flag.String("system-machine-id-path", "", "Optional opt-in system machine-id path updated atomically on clone reset (e.g. /etc/machine-id)")
		k3sCloneReset         = flag.Bool("k3s-clone-reset", false, "Remove k3s-agent certs and node password safely on after-start-from-point before k3s-agent re-joins")
		reloadPIDFile         = flag.String("reload-pid-file", "", "Optional regular PID file to signal with SIGHUP after clone reset (PID > 1 only)")
		uniqueHostname        = flag.Bool("unique-hostname-on-clone", true, "Append fresh 8-hex machine-id suffix to hostname on after-start-from-point")
		beforeCaptureDeadline = flag.Duration("before-capture-deadline", guestservice.DefaultBeforeCaptureDeadline, "Internal before-capture deadline (must be in (0, 4s] inside virtax-init 5s limit)")
		beforeCaptureHook     = flag.String("before-capture-hook", "", "Optional absolute path to pre-freeze executable (no shell interpolation)")
		showVersion           = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("vx-k8s-guest %s\n", version)
		return
	}

	logger := virtax.NewJSONLogger(os.Stdout, slog.LevelInfo)
	permVal, err := strconv.ParseUint(*socketMode, 8, 32)
	if err != nil {
		logger.Error("invalid socket-mode octal value", slog.String("socket_mode", *socketMode), slog.Any("error", err))
		os.Exit(1)
	}
	if *beforeCaptureDeadline <= 0 || *beforeCaptureDeadline > guestservice.MaxBeforeCaptureDeadline {
		logger.Error("invalid before-capture-deadline (must be in (0, 4s] inside virtax-init 5s limit)",
			slog.Duration("got", *beforeCaptureDeadline),
			slog.Duration("max", guestservice.MaxBeforeCaptureDeadline),
		)
		os.Exit(1)
	}
	var resetPaths, resetPrefixes []string
	if *k3sCloneReset {
		resetPaths = guestservice.DefaultK3SResetPaths
		resetPrefixes = guestservice.DefaultResetAllowedPrefixes
	}
	srv, err := guestservice.New(guestservice.Config{
		SocketPath:            *socketPath,
		SocketPerm:            os.FileMode(permVal),
		StateDir:              *stateDir,
		RuntimeDir:            *runtimeDir,
		MachineIDPath:         *machineIDPath,
		SystemMachineIDPath:   *systemMachineIDPath,
		ResetPaths:            resetPaths,
		ResetAllowedPrefixes:  resetPrefixes,
		ReloadPIDFile:         *reloadPIDFile,
		UniqueHostnameOnClone: *uniqueHostname,
		BeforeCaptureDeadline: *beforeCaptureDeadline,
		BeforeCaptureHook:     *beforeCaptureHook,
		SyncFn:                syncFS,
		Logger:                logger,
	})
	if err != nil {
		logger.Error("failed to initialize vx-k8s-guest", slog.Any("error", err))
		os.Exit(1)
	}
	if err := srv.Start(); err != nil {
		logger.Error("failed to start vx-k8s-guest socket server", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("vx-k8s-guest listening",
		slog.String("version", version),
		slog.String("socket", *socketPath),
		slog.String("state_dir", *stateDir),
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	logger.Info("stopping vx-k8s-guest gracefully")
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
	}
}
