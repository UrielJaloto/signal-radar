//go:build integration

package e2e

import "syscall"

func setReceiveBuffer(descriptor uintptr, size int) error {
	return syscall.SetsockoptInt(syscall.Handle(descriptor), syscall.SOL_SOCKET, syscall.SO_RCVBUF, size)
}
