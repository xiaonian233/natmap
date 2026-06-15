package tcpmap

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"
)

func TestNewDefaultMaxConnections(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if mapper.cfg.MaxConnections != defaultMaxConns {
		t.Fatalf("MaxConnections = %d, want %d", mapper.cfg.MaxConnections, defaultMaxConns)
	}
}

func TestNewRejectsNegativeMaxConnections(t *testing.T) {
	_, err := New(Config{
		BindAddr:       &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:    []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		MaxConnections: -1,
	})
	if err == nil {
		t.Fatal("expected error for negative MaxConnections")
	}
}

func TestRegisterConnDropsWhenLimitReached(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:       &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:    []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		MaxConnections: 1,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.active[&tcpPair{}] = struct{}{}

	_, err = mapper.registerConn(nil)
	if !errors.Is(err, errConnectionLimit) {
		t.Fatalf("error = %v, want errConnectionLimit", err)
	}
}

func TestUseDiscoveredLocalPortWhenBindIsEphemeral(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	mapper.useDiscoveredLocalPort(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40000})

	if mapper.cfg.BindAddr.Port != 40000 {
		t.Fatalf("BindAddr.Port = %d, want 40000", mapper.cfg.BindAddr.Port)
	}
}

func TestUseDiscoveredLocalPortKeepsExplicitBind(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.IPv4zero, Port: 30000},
		TargetAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	mapper.useDiscoveredLocalPort(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40000})

	if mapper.cfg.BindAddr.Port != 30000 {
		t.Fatalf("BindAddr.Port = %d, want 30000", mapper.cfg.BindAddr.Port)
	}
}

func TestAdvanceKeepaliveAddrRotates(t *testing.T) {
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers: []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		KeepaliveAddrs: []*net.TCPAddr{
			{IP: net.IPv4(1, 1, 1, 1), Port: 80},
			{IP: net.IPv4(223, 5, 5, 5), Port: 80},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if got := mapper.currentKeepaliveAddr(); got.String() != "1.1.1.1:80" {
		t.Fatalf("currentKeepaliveAddr = %s, want 1.1.1.1:80", got)
	}
	mapper.advanceKeepaliveAddr()
	if got := mapper.currentKeepaliveAddr(); got.String() != "223.5.5.5:80" {
		t.Fatalf("currentKeepaliveAddr = %s, want 223.5.5.5:80", got)
	}
	mapper.advanceKeepaliveAddr()
	if got := mapper.currentKeepaliveAddr(); got.String() != "1.1.1.1:80" {
		t.Fatalf("currentKeepaliveAddr = %s, want 1.1.1.1:80", got)
	}
}

func TestBuildKeepaliveRequestUsesPersistentConnection(t *testing.T) {
	request := buildKeepaliveRequest("1.1.1.1")
	for _, want := range []string{
		"HEAD /natmap-keep-alive HTTP/1.1\r\n",
		"Host: 1.1.1.1\r\n",
		"Connection: keep-alive\r\n",
	} {
		if !strings.Contains(request, want) {
			t.Fatalf("request %q does not contain %q", request, want)
		}
	}
	if strings.Contains(request, "Connection: close") {
		t.Fatalf("request should keep the tcp mapping warm, got %q", request)
	}
}

func acceptedTCPPair(t *testing.T, listener *net.TCPListener, local *net.TCPAddr) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	accepted := make(chan *net.TCPConn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptTCP()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	client, err := dialTCP(t.Context(), local, listener.Addr().(*net.TCPAddr), 3*time.Second)
	if err != nil {
		t.Fatalf("dial tcp pair: %v", err)
	}
	select {
	case server := <-accepted:
		return client, server
	case err := <-acceptErr:
		closeTCPConn(noopLogger{}, "unaccepted test client", client)
		t.Fatalf("accept tcp pair: %v", err)
	case <-time.After(3 * time.Second):
		closeTCPConn(noopLogger{}, "unaccepted test client", client)
		t.Fatal("timeout accepting tcp pair")
	}
	return nil, nil
}

func TestSendKeepaliveDoesNotWaitForResponse(t *testing.T) {
	rawListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen keepalive target: %v", err)
	}
	listener := rawListener.(*net.TCPListener)
	defer listener.Close()
	client, server := acceptedTCPPair(t, listener, nil)
	defer closeTCPConn(noopLogger{}, "test keepalive client", client)

	accepted := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer closeTCPConn(noopLogger{}, "test keepalive server", server)
		buf := make([]byte, 256)
		if _, err := server.Read(buf); err != nil && !errors.Is(err, io.EOF) {
			return
		}
		close(accepted)
		<-release
	}()
	defer func() {
		close(release)
		<-done
	}()

	keepaliveAddr := listener.Addr().(*net.TCPAddr)
	mapper, err := New(Config{
		BindAddr:       &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TargetAddr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:    []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		KeepaliveAddrs: []*net.TCPAddr{keepaliveAddr},
		ProbeTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.keepalive = client
	defer mapper.closeKeepalive()

	result := make(chan error, 1)
	go func() {
		result <- mapper.sendKeepalive(t.Context())
	}()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("sendKeepalive failed: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("sendKeepalive waited for a keepalive response")
	}
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("keepalive target did not receive request")
	}
}

func TestSendKeepaliveClearsDeadlineAfterWrite(t *testing.T) {
	rawListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen keepalive target: %v", err)
	}
	listener := rawListener.(*net.TCPListener)
	defer listener.Close()
	client, server := acceptedTCPPair(t, listener, nil)
	defer closeTCPConn(noopLogger{}, "test keepalive client", client)

	requests := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer closeTCPConn(noopLogger{}, "test keepalive server", server)
		buf := make([]byte, 128)
		seen := 0
		var pending []byte
		for seen < 2 {
			n, err := server.Read(buf)
			if err != nil && !errors.Is(err, io.EOF) {
				return
			}
			pending = append(pending, buf[:n]...)
			for {
				idx := strings.Index(string(pending), "\r\n\r\n")
				if idx < 0 {
					break
				}
				seen++
				requests <- struct{}{}
				pending = pending[idx+4:]
			}
		}
		<-release
	}()
	defer func() {
		close(release)
		<-done
	}()

	mapper, err := New(Config{
		BindAddr:       &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TargetAddr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:    []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
		KeepaliveAddrs: []*net.TCPAddr{listener.Addr().(*net.TCPAddr)},
		ProbeTimeout:   500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.keepalive = client
	defer mapper.closeKeepalive()

	if err := mapper.sendKeepalive(t.Context()); err != nil {
		t.Fatalf("first sendKeepalive failed: %v", err)
	}
	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("keepalive target did not receive first request")
	}

	time.Sleep(2 * mapper.cfg.ProbeTimeout)

	if err := mapper.sendKeepalive(t.Context()); err != nil {
		t.Fatalf("second sendKeepalive failed after old deadline: %v", err)
	}
	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("keepalive target did not receive second request")
	}
}

func TestRecheckClosesExistingKeepaliveBeforeProbe(t *testing.T) {
	rawListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen keepalive target: %v", err)
	}
	listener := rawListener.(*net.TCPListener)
	defer listener.Close()
	client, server := acceptedTCPPair(t, listener, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	defer closeTCPConn(noopLogger{}, "test keepalive client", client)
	defer closeTCPConn(noopLogger{}, "test keepalive server", server)

	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:       &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: client.LocalAddr().(*net.TCPAddr).Port},
		TargetAddr:     &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1},
		STUNServers:    []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 9}},
		KeepaliveAddrs: nil,
		ProbeTimeout:   50 * time.Millisecond,
		Logger:         log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	mapper.keepalive = client

	mapper.recheckMapping(t.Context(), "recheck", true, &failureState{}, failureStateLog{
		Failure:  "mapping recheck failed",
		Restored: "mapping recheck restored",
	}, &failureState{})

	mapper.mu.Lock()
	gotKeepalive := mapper.keepalive
	mapper.mu.Unlock()
	if gotKeepalive != nil {
		t.Fatal("recheck left the old keepalive connection installed")
	}
	if _, err := client.Write([]byte("x")); err == nil {
		t.Fatal("old keepalive connection was still writable after recheck")
	}
	if !strings.Contains(buf.String(), "mapping recheck failed") {
		t.Fatalf("recheck failure was not logged:\n%s", buf.String())
	}
}

func TestLogMappingChangeIncludesUsableRoute(t *testing.T) {
	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.ParseIP("192.0.2.10"), Port: 0},
		TargetAddr:  &net.TCPAddr{IP: net.ParseIP("192.0.2.10"), Port: 25565},
		STUNServers: []*net.TCPAddr{{IP: net.ParseIP("198.51.100.1"), Port: 3478}},
		Logger:      log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	mapper.logMappingChange(
		&net.TCPAddr{IP: net.ParseIP("192.0.2.10"), Port: 40000},
		&net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 62032},
	)

	want := "tcp changed: tcp://203.0.113.10:62032 -> tcp://192.0.2.10:25565 (local tcp://192.0.2.10:40000)\n"
	if got := buf.String(); got != want {
		t.Fatalf("mapping change log = %q, want %q", got, want)
	}
}

func TestTargetFailureLogsOnceUntilRestored(t *testing.T) {
	var buf bytes.Buffer
	mapper, err := New(Config{
		BindAddr:    &net.TCPAddr{IP: net.IPv4zero, Port: 0},
		TargetAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 25565},
		STUNServers: []*net.TCPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 3478}},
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
	if got := strings.Count(line, "tcp target unavailable"); got != 2 {
		t.Fatalf("target unavailable log count = %d, want 2\n%s", got, line)
	}
	if got := strings.Count(line, "tcp target restored"); got != 1 {
		t.Fatalf("target restored log count = %d, want 1\n%s", got, line)
	}
	if strings.Contains(line, "connection refused again") {
		t.Fatalf("repeated target failure was not suppressed:\n%s", line)
	}
}

func TestFailureStateSuppressesRepeatsUntilRestored(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	state := failureState{}

	state.noteFailure(logger, "tcp keep-alive failed", errors.New("boom"))
	state.noteFailure(logger, "tcp keep-alive failed", errors.New("boom again"))
	state.noteRestored(logger, "tcp keep-alive restored")
	state.noteFailure(logger, "tcp keep-alive failed", errors.New("boom after restore"))

	line := buf.String()
	if got := strings.Count(line, "tcp keep-alive failed"); got != 2 {
		t.Fatalf("failure log count = %d, want 2\n%s", got, line)
	}
	if got := strings.Count(line, "tcp keep-alive restored"); got != 1 {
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

func TestIsBenignTCPError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", want: true},
		{name: "eof", err: io.EOF, want: true},
		{name: "closed", err: net.ErrClosed, want: true},
		{name: "wrapped closed", err: &net.OpError{Op: "read", Net: "tcp", Err: net.ErrClosed}, want: true},
		{name: "unexpected", err: errors.New("bad frame"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isBenignTCPError(tt.err); got != tt.want {
				t.Fatalf("isBenignTCPError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
