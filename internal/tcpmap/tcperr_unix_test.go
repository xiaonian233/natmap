//go:build !windows

package tcpmap

import (
	"net"
	"syscall"
	"testing"
)

func TestIsBenignTCPErrorUnix(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "connection reset", err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
		{name: "connection aborted", err: syscall.ECONNABORTED},
		{name: "broken pipe", err: syscall.EPIPE},
		{name: "shutdown", err: syscall.ESHUTDOWN},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !isBenignTCPError(tt.err) {
				t.Fatalf("isBenignTCPError(%v) = false, want true", tt.err)
			}
		})
	}
}
