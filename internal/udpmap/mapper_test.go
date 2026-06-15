package udpmap

import (
	"bytes"
	"errors"
	"log"
	"net"
	"strings"
	"testing"
	"time"
)

func TestNewDefaultMaxSessions(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if mapper.cfg.MaxSessions != defaultMaxSessions {
		t.Fatalf("MaxSessions = %d, want %d", mapper.cfg.MaxSessions, defaultMaxSessions)
	}
}

func TestNewRejectsNegativeMaxSessions(t *testing.T) {
	_, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		MaxSessions: -1,
	})
	if err == nil {
		t.Fatal("expected error for negative MaxSessions")
	}
}

func TestGetOrCreateSessionDropsWhenLimitReached(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		MaxSessions: 1,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.sessions["127.0.0.1:10000"] = &session{}

	_, err = mapper.getOrCreateSession(t.Context(), &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: 10001,
	})
	if !errors.Is(err, errSessionLimit) {
		t.Fatalf("error = %v, want errSessionLimit", err)
	}
	if got := mapper.Snapshot().DroppedPackets; got != 1 {
		t.Fatalf("DroppedPackets = %d, want 1", got)
	}
}

func TestSessionRunDropsSessionOnTargetReadError(t *testing.T) {
	publicConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen public udp: %v", err)
	}
	defer publicConn.Close()

	targetConn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: publicConn.LocalAddr().(*net.UDPAddr).Port})
	if err != nil {
		t.Fatalf("dial target udp: %v", err)
	}
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10000}
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	s := newSession(remote, targetConn)
	mapper.sessions[remote.String()] = s
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.run(t.Context(), publicConn, mapper, 128, func() {
			mapper.dropSession(remote.String(), s)
		})
	}()

	if err := targetConn.Close(); err != nil {
		t.Fatalf("close target conn: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("session run did not exit after target close")
	}
	if got := mapper.Snapshot().Sessions; got != 0 {
		t.Fatalf("sessions = %d, want 0", got)
	}
}

func TestOrderedSTUNServersStartsFromLastSuccessfulServer(t *testing.T) {
	servers := []*net.UDPAddr{
		{IP: net.IPv4(192, 0, 2, 1), Port: 3478},
		{IP: net.IPv4(192, 0, 2, 2), Port: 3478},
		{IP: net.IPv4(192, 0, 2, 3), Port: 3478},
	}
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: servers,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.setSTUNServer(stunCandidate{index: 1, addr: servers[1]})

	got := mapper.orderedSTUNServers()
	want := []int{1, 2, 0}
	if len(got) != len(want) {
		t.Fatalf("orderedSTUNServers length = %d, want %d", len(got), len(want))
	}
	for i, candidate := range got {
		if candidate.index != want[i] {
			t.Fatalf("orderedSTUNServers[%d].index = %d, want %d", i, candidate.index, want[i])
		}
	}
	if snapshot := mapper.Snapshot(); !snapshot.STUNServer.IP.Equal(servers[1].IP) {
		t.Fatalf("Snapshot STUNServer = %s, want %s", snapshot.STUNServer, servers[1])
	}
}

func TestAdvanceKeepaliveAddrRotates(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		KeepaliveAddrs: []*net.UDPAddr{
			{IP: net.IPv4(119, 29, 29, 29), Port: 53},
			{IP: net.IPv4(223, 5, 5, 5), Port: 53},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if got := mapper.currentKeepaliveAddr(); got.String() != "119.29.29.29:53" {
		t.Fatalf("currentKeepaliveAddr = %s, want 119.29.29.29:53", got)
	}
	mapper.advanceKeepaliveAddr()
	if got := mapper.currentKeepaliveAddr(); got.String() != "223.5.5.5:53" {
		t.Fatalf("currentKeepaliveAddr = %s, want 223.5.5.5:53", got)
	}
	mapper.advanceKeepaliveAddr()
	if got := mapper.currentKeepaliveAddr(); got.String() != "119.29.29.29:53" {
		t.Fatalf("currentKeepaliveAddr = %s, want 119.29.29.29:53", got)
	}
}

func TestLegacyKeepaliveAddrBackfillsList(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:      &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:    &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:   []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		KeepaliveAddr: &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 53},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if got := mapper.currentKeepaliveAddr(); got.String() != "1.1.1.1:53" {
		t.Fatalf("currentKeepaliveAddr = %s, want 1.1.1.1:53", got)
	}
}

func TestDiagnosisVerdict(t *testing.T) {
	tests := []struct {
		name           string
		in             Diagnosis
		wantConfidence string
		wantSummary    string
	}{
		{
			name:           "no servers",
			in:             Diagnosis{Reachable: 0},
			wantConfidence: "none",
			wantSummary:    "cannot judge",
		},
		{
			name:           "one server",
			in:             Diagnosis{Reachable: 1, UniqueMappings: 1},
			wantConfidence: "low",
			wantSummary:    "uncertain",
		},
		{
			name:           "stable mapping",
			in:             Diagnosis{Reachable: 3, UniqueMappings: 1},
			wantConfidence: "high",
			wantSummary:    "stable public mapping",
		},
		{
			name:           "changing mapping",
			in:             Diagnosis{Reachable: 3, UniqueMappings: 2},
			wantConfidence: "low",
			wantSummary:    "relay/UPnP may be required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			confidence, summary := diagnosisVerdict(tt.in)
			if confidence != tt.wantConfidence {
				t.Fatalf("confidence = %q, want %q", confidence, tt.wantConfidence)
			}
			if !strings.Contains(summary, tt.wantSummary) {
				t.Fatalf("summary = %q, want substring %q", summary, tt.wantSummary)
			}
		})
	}
}

func TestLogMappingChangeIncludesUsableRoute(t *testing.T) {
	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.ParseIP("192.0.2.10"), Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.ParseIP("192.0.2.10"), Port: 25565},
		STUNServers: []*net.UDPAddr{{IP: net.ParseIP("198.51.100.1"), Port: 3478}},
		Logger:      log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	mapper.logMappingChange(
		&net.UDPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62031},
		&net.UDPAddr{IP: net.ParseIP("192.0.2.10"), Port: 40000},
	)

	want := "udp changed: udp://203.0.113.10:62031 -> udp://192.0.2.10:25565 (local udp://192.0.2.10:40000)\n"
	if got := buf.String(); got != want {
		t.Fatalf("mapping change log = %q, want %q", got, want)
	}
}

func TestTargetFailureLogsOnceUntilRestored(t *testing.T) {
	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 25565},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		Logger:      log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	mapper.noteTargetFailure(errors.New("connection refused"))
	mapper.noteTargetFailure(errors.New("connection refused again"))
	mapper.noteTargetRestored()
	mapper.noteTargetFailure(errors.New("connection refused after restore"))

	line := buf.String()
	if got := strings.Count(line, "udp target unavailable"); got != 2 {
		t.Fatalf("target unavailable log count = %d, want 2\n%s", got, line)
	}
	if got := strings.Count(line, "udp target restored"); got != 1 {
		t.Fatalf("target restored log count = %d, want 1\n%s", got, line)
	}
	if strings.Contains(line, "connection refused again") {
		t.Fatalf("repeated target failure was not suppressed:\n%s", line)
	}
}

func TestGetOrCreateSessionDoesNotRestoreUDPTarget(t *testing.T) {
	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:    &net.UDPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 25565},
		STUNServers: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		Logger:      log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.noteTargetFailure(errors.New("target closed"))

	targetConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen target udp: %v", err)
	}
	defer targetConn.Close()
	mapper.cfg.TargetAddr = targetConn.LocalAddr().(*net.UDPAddr)

	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10000}
	session, err := mapper.getOrCreateSession(t.Context(), remote)
	if err != nil {
		t.Fatalf("getOrCreateSession failed: %v", err)
	}
	defer func() {
		if err := session.close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("close session: %v", err)
		}
	}()

	if strings.Contains(buf.String(), "udp target restored") {
		t.Fatalf("target restored after creating session:\n%s", buf.String())
	}

	mapper.noteTargetFailure(errors.New("target still closed"))
	if got := strings.Count(buf.String(), "udp target unavailable"); got != 1 {
		t.Fatalf("target unavailable log count = %d, want 1\n%s", got, buf.String())
	}
}

func TestFailureStateSuppressesRepeatsUntilRestored(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	state := failureState{}

	state.noteFailure(logger, "keep-alive send failed", errors.New("boom"))
	state.noteFailure(logger, "keep-alive send failed", errors.New("boom again"))
	state.noteRestored(logger, "keep-alive restored")
	state.noteFailure(logger, "keep-alive send failed", errors.New("boom after restore"))

	line := buf.String()
	if got := strings.Count(line, "keep-alive send failed"); got != 2 {
		t.Fatalf("failure log count = %d, want 2\n%s", got, line)
	}
	if got := strings.Count(line, "keep-alive restored"); got != 1 {
		t.Fatalf("restore log count = %d, want 1\n%s", got, line)
	}
	if strings.Contains(line, "boom again") {
		t.Fatalf("repeated failure was not suppressed:\n%s", line)
	}
}

func TestFailureStateEmptyRestoreMessageOnlyClearsState(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	state := failureState{}

	state.noteFailure(logger, "post-keepalive mapping check failed", errors.New("boom"))
	state.noteRestored(logger, "")
	state.noteFailure(logger, "post-keepalive mapping check failed", errors.New("boom again"))

	line := buf.String()
	if got := strings.Count(line, "post-keepalive mapping check failed"); got != 2 {
		t.Fatalf("failure log count = %d, want 2\n%s", got, line)
	}
	if strings.Contains(line, "\n\n") {
		t.Fatalf("empty restore message produced a blank log line:\n%q", line)
	}
}
