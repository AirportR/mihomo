package miu

import (
	"net"
	"syscall"
)

// FIONREAD checks for queued bytes without consuming TLS records.
func connAlive(c net.Conn) (alive, pending bool) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return true, false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return false, false
	}
	const fionread = 0x4004667f
	var size [4]byte
	var count uint32
	var queryErr error
	err = rc.Control(func(fd uintptr) {
		queryErr = syscall.WSAIoctl(syscall.Handle(fd), fionread, nil, 0, &size[0], 4, &count, nil, 0)
	})
	return err == nil && queryErr == nil, size != [4]byte{}
}
