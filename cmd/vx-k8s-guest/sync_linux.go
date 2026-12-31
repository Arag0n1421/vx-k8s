//go:build linux

package main

import "syscall"

func syncFS() error {
	syscall.Sync()
	return nil
}
