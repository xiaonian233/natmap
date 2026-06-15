package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"natmap/internal/tcpmap"
	"natmap/internal/udpmap"
	"natmap/internal/wancheck"
)

func TestResolveStatusInterval(t *testing.T) {
	tests := []struct {
		name     string
		interval time.Duration
		json     bool
		want     time.Duration
	}{
		{name: "off by default", want: 0},
		{name: "explicit interval", interval: 5 * time.Second, want: 5 * time.Second},
		{name: "json implies default", json: true, want: defaultStatusInterval},
		{name: "explicit interval wins over json", interval: 2 * time.Second, json: true, want: 2 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveStatusInterval(tt.interval, tt.json); got != tt.want {
				t.Fatalf("resolveStatusInterval(%s, %v) = %s, want %s", tt.interval, tt.json, got, tt.want)
			}
		})
	}
}

func TestStatusPrintersDisabledWhenIntervalZero(t *testing.T) {
	udpStatus, tcpStatus := statusPrinters(appConfig{Logger: log.New(&bytes.Buffer{}, "", 0)}, 0, nil)
	if udpStatus != nil || tcpStatus != nil {
		t.Fatal("statusPrinters returned non-nil callbacks when status is disabled")
	}
}

func TestStatusPrintersSelectFormat(t *testing.T) {
	logger := log.New(&bytes.Buffer{}, "", 0)

	udpText, tcpText := statusPrinters(appConfig{Logger: logger}, time.Second, nil)
	if udpText == nil || tcpText == nil {
		t.Fatal("text status printers should be non-nil when enabled")
	}

	var buf bytes.Buffer
	udpJSON, tcpJSON := statusPrinters(appConfig{JSONStatus: true, Logger: logger}, time.Second, newSyncWriter(&buf))
	if udpJSON == nil || tcpJSON == nil {
		t.Fatal("json status printers should be non-nil when enabled")
	}
	udpJSON(context.Background(), udpmap.Snapshot{StartedAt: time.Now()})
	tcpJSON(context.Background(), tcpmap.Snapshot{StartedAt: time.Now()})
	if buf.Len() == 0 {
		t.Fatal("json status printers wrote nothing to the shared sink")
	}
}

func TestSyncWriterSerializesConcurrentJSONStatus(t *testing.T) {
	var buf bytes.Buffer
	sink := newSyncWriter(&buf)
	snapshot := udpmap.Snapshot{
		StartedAt:  time.Now(),
		External:   &net.UDPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		Target:     &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
		STUNServer: &net.UDPAddr{IP: net.ParseIP("198.51.100.20"), Port: 3478},
	}

	const writers = 50
	var wg sync.WaitGroup
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func() {
			defer wg.Done()
			// A fresh encoder per goroutine, all sharing one sink, mirrors how
			// runApp wires a separate printer per port over a shared stream.
			jsonStatusPrinter(sink)(context.Background(), snapshot)
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != writers {
		t.Fatalf("got %d status lines, want %d", len(lines), writers)
	}
	for i, line := range lines {
		var event statusEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("status line %d is not valid JSON: %v\n%q", i, err, line)
		}
		if event.Type != "status" {
			t.Fatalf("status line %d Type = %q, want status", i, event.Type)
		}
	}
}

func TestFormatBytes(t *testing.T) {
	tests := []struct {
		name string
		in   uint64
		want string
	}{
		{name: "bytes", in: 12, want: "12B"},
		{name: "kib", in: 1536, want: "1.5KiB"},
		{name: "mib", in: 2 * 1024 * 1024, want: "2.0MiB"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatBytes(tt.in); got != tt.want {
				t.Fatalf("formatBytes(%d) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestFormatTarget(t *testing.T) {
	tests := []struct {
		name string
		in   udpmap.Snapshot
		want string
	}{
		{
			name: "test mode",
			in:   udpmap.Snapshot{TestMode: true},
			want: "test",
		},
		{
			name: "target address",
			in: udpmap.Snapshot{
				Target: &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
			},
			want: "udp://127.0.0.1:25565",
		},
		{
			name: "missing target",
			in:   udpmap.Snapshot{},
			want: "-",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatTarget(tt.in); got != tt.want {
				t.Fatalf("formatTarget() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatIdle(t *testing.T) {
	if got := formatIdle(time.Time{}); got != "none" {
		t.Fatalf("formatIdle(zero) = %q, want none", got)
	}
}

func TestStatusPrinterIncludesSessionLimitAndDroppedPackets(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)

	textStatusPrinter(logger)(context.Background(), udpmap.Snapshot{
		StartedAt:      time.Now(),
		External:       &net.UDPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		Local:          &net.UDPAddr{IP: net.IPv4zero, Port: 40000},
		Target:         &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
		STUNServer:     &net.UDPAddr{IP: net.ParseIP("198.51.100.20"), Port: 3478},
		Diagnosis:      udpmap.Diagnosis{Enabled: true, Confidence: "high", UniqueMappings: 1, Reachable: 3},
		Sessions:       2,
		MaxSessions:    1024,
		DroppedPackets: 3,
	})

	line := buf.String()
	for _, want := range []string{
		"sessions=2/1024",
		"dropped=3",
		"external=udp://203.0.113.10:62031",
		"stun=udp://198.51.100.20:3478",
		"nat=high/1map/3ok",
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("status line %q does not contain %q", line, want)
		}
	}
}

func TestJSONStatusPrinter(t *testing.T) {
	var buf bytes.Buffer
	jsonStatusPrinter(&buf)(context.Background(), udpmap.Snapshot{
		StartedAt:          time.Now().Add(-5 * time.Second),
		External:           &net.UDPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		Local:              &net.UDPAddr{IP: net.IPv4zero, Port: 40000},
		Target:             &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
		STUNServer:         &net.UDPAddr{IP: net.ParseIP("198.51.100.20"), Port: 3478},
		Diagnosis:          udpmap.Diagnosis{Enabled: true, Confidence: "high", UniqueMappings: 1, Reachable: 3, Stable: true},
		Sessions:           2,
		MaxSessions:        1024,
		DroppedPackets:     3,
		PacketsFromClients: 10,
		BytesFromClients:   100,
		PacketsToClients:   9,
		BytesToClients:     90,
		KeepalivesSent:     4,
		MappingChecks:      2,
		MappingChanges:     1,
	})

	var event statusEvent
	if err := json.Unmarshal(buf.Bytes(), &event); err != nil {
		t.Fatalf("json status did not decode: %v\n%s", err, buf.String())
	}
	if event.Type != "status" {
		t.Fatalf("Type = %q, want status", event.Type)
	}
	if event.External != "203.0.113.10:62031" {
		t.Fatalf("External = %q", event.External)
	}
	if event.Target != "127.0.0.1:25565" {
		t.Fatalf("Target = %q", event.Target)
	}
	if event.NAT.Confidence != "high" || !event.NAT.Stable {
		t.Fatalf("NAT = %+v, want high stable", event.NAT)
	}
	if event.Sessions.Active != 2 || event.Sessions.Max != 1024 || event.Sessions.Dropped != 3 {
		t.Fatalf("Sessions = %+v", event.Sessions)
	}
	if event.Traffic.PacketsIn != 10 || event.Traffic.BytesOut != 90 {
		t.Fatalf("Traffic = %+v", event.Traffic)
	}
}

func TestTCPStatusPrinterIncludesProtocolAndConnectionStats(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)

	textTCPStatusPrinter(logger)(context.Background(), tcpmap.Snapshot{
		StartedAt:      time.Now(),
		External:       &net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		Local:          &net.TCPAddr{IP: net.IPv4zero, Port: 40000},
		Target:         &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
		STUNServer:     &net.TCPAddr{IP: net.ParseIP("198.51.100.20"), Port: 3478},
		Connections:    2,
		MaxConnections: 256,
		DroppedConns:   3,
	})

	line := buf.String()
	for _, want := range []string{
		"tcp status:",
		"conns=2/256",
		"dropped=3",
		"external=tcp://203.0.113.10:62031",
		"stun=tcp://198.51.100.20:3478",
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("status line %q does not contain %q", line, want)
		}
	}
}

func TestJSONTCPStatusPrinter(t *testing.T) {
	var buf bytes.Buffer
	jsonTCPStatusPrinter(&buf)(context.Background(), tcpmap.Snapshot{
		StartedAt:        time.Now().Add(-5 * time.Second),
		External:         &net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		Local:            &net.TCPAddr{IP: net.IPv4zero, Port: 40000},
		Target:           &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 25565},
		STUNServer:       &net.TCPAddr{IP: net.ParseIP("198.51.100.20"), Port: 3478},
		Connections:      2,
		MaxConnections:   256,
		DroppedConns:     3,
		BytesFromClients: 100,
		BytesToClients:   90,
		KeepalivesSent:   4,
		MappingChecks:    2,
		MappingChanges:   1,
	})

	var event statusEvent
	if err := json.Unmarshal(buf.Bytes(), &event); err != nil {
		t.Fatalf("json status did not decode: %v\n%s", err, buf.String())
	}
	if event.Protocol != "tcp" {
		t.Fatalf("Protocol = %q, want tcp", event.Protocol)
	}
	if event.External != "203.0.113.10:62031" {
		t.Fatalf("External = %q", event.External)
	}
	if event.Target != "127.0.0.1:25565" {
		t.Fatalf("Target = %q", event.Target)
	}
	if event.Sessions.Active != 2 || event.Sessions.Max != 256 || event.Sessions.Dropped != 3 {
		t.Fatalf("Sessions = %+v", event.Sessions)
	}
	if event.Traffic.BytesIn != 100 || event.Traffic.BytesOut != 90 {
		t.Fatalf("Traffic = %+v", event.Traffic)
	}
}

func TestFormatDiagnosis(t *testing.T) {
	tests := []struct {
		name string
		in   udpmap.Diagnosis
		want string
	}{
		{name: "disabled", in: udpmap.Diagnosis{}, want: "off"},
		{name: "no answer", in: udpmap.Diagnosis{Enabled: true, Confidence: "none"}, want: "none/0ok"},
		{name: "stable", in: udpmap.Diagnosis{Enabled: true, Confidence: "high", UniqueMappings: 1, Reachable: 4}, want: "high/1map/4ok"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatDiagnosis(tt.in); got != tt.want {
				t.Fatalf("formatDiagnosis() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatTCPWANResult(t *testing.T) {
	addr := &net.TCPAddr{IP: net.IPv4(203, 0, 113, 10), Port: 62032}
	tests := []struct {
		name   string
		result wancheck.Result
		want   string
	}{
		{name: "open", result: wancheck.Result{Status: wancheck.StatusOpen, Service: "ifconfig.co"}, want: "tcp://203.0.113.10:62032 open (ifconfig.co)"},
		{name: "closed", result: wancheck.Result{Status: wancheck.StatusClosed, Service: "ifconfig.co"}, want: "tcp://203.0.113.10:62032 closed (ifconfig.co)"},
		{
			name: "mismatch",
			result: wancheck.Result{
				Status:    wancheck.StatusUnknown,
				Service:   "ifconfig.co",
				CheckedIP: net.IPv4(198, 51, 100, 9),
				Reason:    wancheck.ReasonPublicIPMismatch,
			},
			want: "tcp://203.0.113.10:62032 unknown (ifconfig.co saw 198.51.100.9)",
		},
		{name: "unavailable", result: wancheck.Result{Status: wancheck.StatusUnknown}, want: "tcp://203.0.113.10:62032 unknown (checkers unavailable)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatTCPWANResult(addr, tt.result); got != tt.want {
				t.Fatalf("formatTCPWANResult() = %q, want %q", got, tt.want)
			}
		})
	}
}
