//go:build windows

package tcpmap

import (
	"net"
	"syscall"
	"testing"
)

func TestIsBenignTCPErrorWindows(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "connection reset", err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.WSAECONNRESET}},
		{name: "connection aborted", err: syscall.WSAECONNABORTED},
		{name: "network name deleted", err: syscall.ERROR_NETNAME_DELETED},
		{name: "broken pipe", err: syscall.ERROR_BROKEN_PIPE},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !isBenignTCPError(tt.err) {
				t.Fatalf("isBenignTCPError(%v) = false, want true", tt.err)
			}
		})
	}
}
