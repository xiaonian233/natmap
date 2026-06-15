//go:build windows

package tcpmap

import (
	"errors"
	"io"
	"net"
	"os"
	"syscall"
)

func isBenignTCPError(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
		return true
	}
	if errors.Is(err, os.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	for _, errno := range []syscall.Errno{
		syscall.WSAECONNRESET,
		syscall.WSAECONNABORTED,
		syscall.ERROR_NETNAME_DELETED,
		syscall.ERROR_BROKEN_PIPE,
		syscall.ERROR_OPERATION_ABORTED,
	} {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}
