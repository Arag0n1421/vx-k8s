//go:build !linux

package guestservice

import (
	"errors"
	"fmt"
	"syscall"
)

func applyHostname(_ string) error {
	return nil
}

func refreshKernelEntropy(_ []byte) error {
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
