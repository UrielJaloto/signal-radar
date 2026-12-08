//go:build integration && !windows

package e2e

import "syscall"

func setReceiveBuffer(descriptor uintptr, size int) error {
	return syscall.SetsockoptInt(int(descriptor), syscall.SOL_SOCKET, syscall.SO_RCVBUF, size)
}
