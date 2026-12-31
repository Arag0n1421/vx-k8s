//go:build linux

package guestservice

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// rndAddEntropy matches Linux's _IOW('R', 0x03, struct { int; int; }) ioctl
// (include/uapi/linux/random.h).
const rndAddEntropy = 0x40085203

const maxEntropySeedBytes = 4096

func applyHostname(hostname string) error {
	if hostname == "" {
		return errors.New("hostname must not be empty")
	}
	return syscall.Sethostname([]byte(hostname))
}

// refreshKernelEntropy writes fresh CSPRNG bytes to /dev/urandom and mixes them
// via RNDADDENTROPY so cloned microVMs immediately diverge from their parent
// checkpoint's CRNG state. Callers should log a structured warning (and never
// crash the hook) when running unprivileged (EPERM/EACCES/ENOTTY/EROFS).
func refreshKernelEntropy(seed []byte) error {
	if len(seed) == 0 || len(seed) > maxEntropySeedBytes {
		return fmt.Errorf("invalid entropy seed length %d (want 1..%d)", len(seed), maxEntropySeedBytes)
	}

	f, err := os.OpenFile("/dev/urandom", os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open /dev/urandom: %w", err)
	}
	defer func() { _ = f.Close() }()

	if _, err := f.Write(seed); err != nil {
		return fmt.Errorf("write /dev/urandom: %w", err)
	}

	// struct rand_pool_info { int entropy_count; int buf_size; __u32 buf[]; }
	paddedData := (len(seed) + 3) &^ 3
	payload := make([]byte, 8+paddedData)
	binary.NativeEndian.PutUint32(payload[0:4], uint32(len(seed)*8)) // entropy_count (bits)
	binary.NativeEndian.PutUint32(payload[4:8], uint32(len(seed)))   // buf_size (bytes)
	copy(payload[8:], seed)

	_, _, errno := syscall.Syscall(
		syscall.SYS_IOCTL,
		f.Fd(),
		rndAddEntropy,
		uintptr(unsafe.Pointer(&payload[0])),
	)
	runtime.KeepAlive(payload)
	if errno != 0 {
		return fmt.Errorf("ioctl RNDADDENTROPY: %w", errno)
	}
	return nil
}

func sendSIGHUP(pid int) error {
	if pid <= 1 {
		return fmt.Errorf("refusing to send SIGHUP to invalid pid %d (must be > 1)", pid)
	}
	return syscall.Kill(pid, syscall.SIGHUP)
}

func isUnprivilegedOrUnsupported(err error) bool {
	return errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EROFS) ||
		errors.Is(err, syscall.ENOTTY)
}
