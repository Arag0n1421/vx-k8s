//go:build !linux

package main

func syncFS() error {
	return nil
}
