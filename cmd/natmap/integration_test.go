package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"natmap/internal/stun"
	"natmap/internal/tcpmap"
	"natmap/internal/udpmap"
)

func TestUDPTestResponder(t *testing.T) {
	skipWithoutLocalUDP(t)

	udpSTUN, udpSTUNErrs := startFakeUDPSTUN(t)
	ctx, cancel := context.WithCancel(context.Background())
	udpMappings := make(chan udpmap.Mapping, 1)
	udpMapper, err := udpmap.New(udpmap.Config{
		BindAddr:        &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TestMode:        true,
		STUNServers:     []*net.UDPAddr{udpSTUN},
		Interval:        time.Hour,
		RecheckInterval: time.Hour,
		ProbeTimeout:    time.Second,
		Logger:          log.New(io.Discard, "", 0),
		OnMapping: func(_ context.Context, mapping udpmap.Mapping) error {
			sendLatestUDPMapping(udpMappings, mapping)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("create udp mapper: %v", err)
	}
	run := startMapperRun(ctx, udpMapper.Run)
	t.Cleanup(func() {
		cancel()
		run.expectExit(t, "udp")
	})

	udpMapping := waitUDPMapping(t, udpMappings, run.done, run.getErr, udpSTUNErrs)
	reply := udpRoundTrip(t, udpMapping.External, "hello")
	if !strings.Contains(reply, "It works! - natmap") {
		t.Fatalf("udp test response = %q", reply)
	}
}

func TestTCPTestResponder(t *testing.T) {
	tcpSTUN := startFakeTCPSTUN(t)
	tcpKeepalive := startFakeTCPKeepalive(t)

	ctx, cancel := context.WithCancel(context.Background())
	tcpMappings := make(chan tcpmap.Mapping, 1)
	tcpMapper, err := tcpmap.New(tcpmap.Config{
		BindAddr:        &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TestMode:        true,
		STUNServers:     []*net.TCPAddr{tcpSTUN},
		KeepaliveAddrs:  []*net.TCPAddr{tcpKeepalive},
		Interval:        time.Hour,
		RecheckInterval: time.Hour,
		ProbeTimeout:    time.Second,
		Logger:          log.New(io.Discard, "", 0),
		OnMapping: func(_ context.Context, mapping tcpmap.Mapping) error {
			sendLatestTCPMapping(tcpMappings, mapping)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("create tcp mapper: %v", err)
	}
	run := startMapperRun(ctx, tcpMapper.Run)
	t.Cleanup(func() {
		cancel()
		run.expectExit(t, "tcp")
	})

	tcpMapping := waitTCPMapping(t, tcpMappings, run.done, run.getErr)
	waitForTCPTestResponder(t, tcpMapping.External)
}

func TestUDPForwardingToLocalTarget(t *testing.T) {
	skipWithoutLocalUDP(t)

	udpSTUN, udpSTUNErrs := startFakeUDPSTUN(t)
	targetAddr := startUDPEchoTarget(t)
	ctx, cancel := context.WithCancel(context.Background())
	udpMappings := make(chan udpmap.Mapping, 1)
	udpMapper, err := udpmap.New(udpmap.Config{
		BindAddr:        &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TargetAddr:      targetAddr,
		STUNServers:     []*net.UDPAddr{udpSTUN},
		Interval:        time.Hour,
		RecheckInterval: time.Hour,
		SessionTTL:      time.Hour,
		ProbeTimeout:    time.Second,
		Logger:          log.New(io.Discard, "", 0),
		OnMapping: func(_ context.Context, mapping udpmap.Mapping) error {
			sendLatestUDPMapping(udpMappings, mapping)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("create udp mapper: %v", err)
	}
	run := startMapperRun(ctx, udpMapper.Run)
	t.Cleanup(func() {
		cancel()
		run.expectExit(t, "udp")
	})

	udpMapping := waitUDPMapping(t, udpMappings, run.done, run.getErr, udpSTUNErrs)
	reply := udpRoundTrip(t, udpMapping.External, "hello")
	if reply != "udp-target:hello" {
		t.Fatalf("udp forwarded reply = %q, want udp-target:hello", reply)
	}
}

func TestTCPForwardingToLocalTarget(t *testing.T) {
	tcpSTUN := startFakeTCPSTUN(t)
	tcpKeepalive := startFakeTCPKeepalive(t)
	targetAddr := startTCPEchoTarget(t)
	ctx, cancel := context.WithCancel(context.Background())
	tcpMappings := make(chan tcpmap.Mapping, 1)
	tcpMapper, err := tcpmap.New(tcpmap.Config{
		BindAddr:        &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		TargetAddr:      targetAddr,
		STUNServers:     []*net.TCPAddr{tcpSTUN},
		KeepaliveAddrs:  []*net.TCPAddr{tcpKeepalive},
		Interval:        time.Hour,
		RecheckInterval: time.Hour,
		ProbeTimeout:    time.Second,
		Logger:          log.New(io.Discard, "", 0),
		OnMapping: func(_ context.Context, mapping tcpmap.Mapping) error {
			sendLatestTCPMapping(tcpMappings, mapping)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("create tcp mapper: %v", err)
	}
	run := startMapperRun(ctx, tcpMapper.Run)
	t.Cleanup(func() {
		cancel()
		run.expectExit(t, "tcp")
	})

	tcpMapping := waitTCPMapping(t, tcpMappings, run.done, run.getErr)
	reply := waitForTCPForwarding(t, tcpMapping.External, "hello")
	if reply != "tcp-target:hello" {
		t.Fatalf("tcp forwarded reply = %q, want tcp-target:hello", reply)
	}
}

func TestFakeUDPSTUNReplies(t *testing.T) {
	skipWithoutLocalUDP(t)

	addr, serverErrs := startFakeUDPSTUN(t)
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		t.Fatalf("dial fake udp stun: %v", err)
	}
	defer conn.Close()

	txID := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	if _, err := conn.Write(stun.BuildBindingRequest(txID)); err != nil {
		t.Fatalf("write stun request: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	buf := make([]byte, 1500)
	n, err := conn.Read(buf)
	if err != nil {
		select {
		case serverErr := <-serverErrs:
			t.Fatalf("read stun response: %v; server error: %v", err, serverErr)
		default:
		}
		t.Fatalf("read stun response: %v", err)
	}
	mapped, err := stun.ParseMappedAddress(buf[:n], txID)
	if err != nil {
		t.Fatalf("parse stun response: %v", err)
	}
	local := conn.LocalAddr().(*net.UDPAddr)
	if !mapped.IP.Equal(local.IP) || mapped.Port != local.Port {
		t.Fatalf("mapped = %s, want %s", mapped, local)
	}
}

func skipWithoutLocalUDP(t *testing.T) {
	t.Helper()
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Skipf("local UDP unavailable: %v", err)
	}
	defer server.Close()

	received := make(chan *net.UDPAddr, 1)
	go func() {
		buf := make([]byte, 8)
		n, remote, err := server.ReadFromUDP(buf)
		if err != nil {
			return
		}
		if string(buf[:n]) != "ping" {
			return
		}
		received <- remote
		_, _ = server.WriteToUDP([]byte("pong"), remote)
	}()

	client, err := net.DialUDP("udp4", nil, server.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Skipf("local UDP unavailable: %v", err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("ping")); err != nil {
		t.Skipf("local UDP unavailable: %v", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Skipf("local UDP unavailable: %v", err)
	}
	buf := make([]byte, 8)
	n, err := client.Read(buf)
	if err != nil {
		t.Skipf("local UDP loopback unavailable: %v", err)
	}
	if string(buf[:n]) != "pong" {
		t.Skipf("local UDP loopback returned %q, want pong", buf[:n])
	}
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Skip("local UDP loopback server did not record packet")
	}
}

type mapperRun struct {
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func startMapperRun(ctx context.Context, run func(context.Context) error) *mapperRun {
	m := &mapperRun{done: make(chan struct{})}
	go func() {
		err := run(ctx)
		m.mu.Lock()
		m.err = err
		m.mu.Unlock()
		close(m.done)
	}()
	return m
}

func (m *mapperRun) getErr() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

func (m *mapperRun) expectExit(t *testing.T, protocol string) {
	t.Helper()
	select {
	case <-m.done:
		if err := m.getErr(); err != nil {
			t.Errorf("%s mapper exited with error: %v", protocol, err)
		}
	case <-time.After(3 * time.Second):
		t.Errorf("%s mapper did not stop", protocol)
	}
}

func sendLatestUDPMapping(ch chan udpmap.Mapping, mapping udpmap.Mapping) {
	select {
	case ch <- mapping:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- mapping:
	default:
	}
}

func sendLatestTCPMapping(ch chan tcpmap.Mapping, mapping tcpmap.Mapping) {
	select {
	case ch <- mapping:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- mapping:
	default:
	}
}

func waitUDPMapping(
	t *testing.T,
	mappings <-chan udpmap.Mapping,
	done <-chan struct{},
	runErr func() error,
	stunErrs <-chan error,
) udpmap.Mapping {
	t.Helper()
	select {
	case mapping := <-mappings:
		return mapping
	case <-done:
		t.Fatalf("udp mapper exited before mapping: %v", runErr())
	case err := <-stunErrs:
		t.Fatalf("fake udp stun failed before mapping: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for udp mapping")
	}
	return udpmap.Mapping{}
}

func waitTCPMapping(
	t *testing.T,
	mappings <-chan tcpmap.Mapping,
	done <-chan struct{},
	runErr func() error,
) tcpmap.Mapping {
	t.Helper()
	select {
	case mapping := <-mappings:
		return mapping
	case <-done:
		t.Fatalf("tcp mapper exited before mapping: %v", runErr())
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for tcp mapping")
	}
	return tcpmap.Mapping{}
}

func waitForTCPTestResponder(t *testing.T, addr *net.TCPAddr) {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		reply, err := tcpHTTPTestOnce(addr, 200*time.Millisecond)
		if err == nil && strings.Contains(reply, "It works! - natmap") {
			return
		}
		lastErr = err
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("tcp test responder at %s did not become ready: %v", addr, lastErr)
}

func tcpHTTPTestOnce(addr *net.TCPAddr, timeout time.Duration) (string, error) {
	conn, err := net.DialTimeout("tcp4", addr.String(), timeout)
	if err != nil {
		return "", fmt.Errorf("dial tcp test responder: %w", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return "", fmt.Errorf("set tcp test deadline: %w", err)
	}
	request := fmt.Sprintf("GET / HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", addr)
	if _, err := conn.Write([]byte(request)); err != nil {
		return "", fmt.Errorf("send tcp test request: %w", err)
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		return "", fmt.Errorf("read tcp test response: %w", err)
	}
	return string(buf[:n]), nil
}

func startUDPEchoTarget(t *testing.T) *net.UDPAddr {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp echo target: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 1500)
		for {
			n, remote, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			reply := append([]byte("udp-target:"), buf[:n]...)
			if _, err := conn.WriteToUDP(reply, remote); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close udp echo target: %v", err)
		}
		<-done
	})
	return cloneUDPTestAddr(conn.LocalAddr().(*net.UDPAddr))
}

func udpRoundTrip(t *testing.T, addr *net.UDPAddr, payload string) string {
	t.Helper()
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		t.Fatalf("dial udp mapper: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(payload)); err != nil {
		t.Fatalf("send udp payload: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set udp read deadline: %v", err)
	}
	buf := make([]byte, 1500)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read udp reply: %v", err)
	}
	return string(buf[:n])
}

func startTCPEchoTarget(t *testing.T) *net.TCPAddr {
	t.Helper()
	raw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp echo target: %v", err)
	}
	listener := raw.(*net.TCPListener)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			go handleTCPEchoTarget(conn)
		}
	}()
	t.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close tcp echo target: %v", err)
		}
		<-done
	})
	return cloneTCPTestAddr(listener.Addr().(*net.TCPAddr))
}

func handleTCPEchoTarget(conn *net.TCPConn) {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		return
	}
	_, _ = conn.Write(append([]byte("tcp-target:"), buf[:n]...))
}

func waitForTCPForwarding(t *testing.T, addr *net.TCPAddr, payload string) string {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		reply, err := tcpRoundTripOnce(addr, payload, 200*time.Millisecond)
		if err == nil {
			return reply
		}
		lastErr = err
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("tcp forwarding at %s did not become ready: %v", addr, lastErr)
	return ""
}

func tcpRoundTripOnce(addr *net.TCPAddr, payload string, timeout time.Duration) (string, error) {
	conn, err := net.DialTimeout("tcp4", addr.String(), timeout)
	if err != nil {
		return "", fmt.Errorf("dial tcp mapper: %w", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return "", fmt.Errorf("set tcp deadline: %w", err)
	}
	if _, err := conn.Write([]byte(payload)); err != nil {
		return "", fmt.Errorf("send tcp payload: %w", err)
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		return "", fmt.Errorf("read tcp reply: %w", err)
	}
	return string(buf[:n]), nil
}

func startFakeUDPSTUN(t *testing.T) (*net.UDPAddr, <-chan error) {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen fake udp stun: %v", err)
	}
	done := make(chan struct{})
	firstErr := make(chan error, 1)
	go func() {
		defer close(done)
		buf := make([]byte, 1500)
		for {
			n, remote, err := conn.ReadFromUDP(buf)
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					sendFirstErr(firstErr, err)
				}
				return
			}
			txID, ok := stun.TransactionID(buf[:n])
			if !ok {
				sendFirstErr(firstErr, errors.New("fake udp stun received non-stun packet"))
				continue
			}
			if _, err := conn.WriteToUDP(buildTestSTUNResponse(txID, remote), remote); err != nil {
				sendFirstErr(firstErr, err)
				return
			}
		}
	}()
	select {
	case err := <-firstErr:
		t.Fatalf("start fake udp stun: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close fake udp stun: %v", err)
		}
		<-done
	})
	return cloneUDPTestAddr(conn.LocalAddr().(*net.UDPAddr)), firstErr
}

func sendFirstErr(ch chan error, err error) {
	select {
	case ch <- err:
	default:
	}
}

func startFakeTCPSTUN(t *testing.T) *net.TCPAddr {
	t.Helper()
	raw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake tcp stun: %v", err)
	}
	listener := raw.(*net.TCPListener)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			go handleFakeTCPSTUNConn(conn)
		}
	}()
	t.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close fake tcp stun: %v", err)
		}
		<-done
	})
	return cloneTCPTestAddr(listener.Addr().(*net.TCPAddr))
}

func handleFakeTCPSTUNConn(conn *net.TCPConn) {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return
	}
	packet, err := readTestSTUNMessage(conn)
	if err != nil {
		return
	}
	txID, ok := stun.TransactionID(packet)
	if !ok {
		return
	}
	remote, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok {
		return
	}
	mapped := &net.UDPAddr{IP: remote.IP, Port: remote.Port}
	if _, err := conn.Write(buildTestSTUNResponse(txID, mapped)); err != nil {
		return
	}
}

func readTestSTUNMessage(r io.Reader) ([]byte, error) {
	header := make([]byte, 20)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	msgLen := int(binary.BigEndian.Uint16(header[2:4]))
	packet := make([]byte, len(header)+msgLen)
	copy(packet, header)
	if msgLen == 0 {
		return packet, nil
	}
	if _, err := io.ReadFull(r, packet[len(header):]); err != nil {
		return nil, err
	}
	return packet, nil
}

func startFakeTCPKeepalive(t *testing.T) *net.TCPAddr {
	t.Helper()
	raw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake tcp keepalive: %v", err)
	}
	listener := raw.(*net.TCPListener)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			go drainTCPConn(conn)
		}
	}()
	t.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close fake tcp keepalive: %v", err)
		}
		<-done
	})
	return cloneTCPTestAddr(listener.Addr().(*net.TCPAddr))
}

func drainTCPConn(conn *net.TCPConn) {
	defer conn.Close()
	buf := make([]byte, 1024)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return
		}
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

func buildTestSTUNResponse(txID [12]byte, addr *net.UDPAddr) []byte {
	const (
		bindingSuccess = 0x0101
		xorMappedAddr  = 0x0020
		magicCookie    = 0x2112A442
		ipv4Family     = 0x01
	)

	attr := make([]byte, 12)
	binary.BigEndian.PutUint16(attr[0:2], xorMappedAddr)
	binary.BigEndian.PutUint16(attr[2:4], 8)
	attr[5] = ipv4Family

	ipRaw := binary.BigEndian.Uint32(addr.IP.To4()) ^ magicCookie
	portRaw := uint16(addr.Port) ^ uint16(magicCookie>>16)
	binary.BigEndian.PutUint16(attr[6:8], portRaw)
	binary.BigEndian.PutUint32(attr[8:12], ipRaw)

	packet := make([]byte, 20+len(attr))
	binary.BigEndian.PutUint16(packet[0:2], bindingSuccess)
	binary.BigEndian.PutUint16(packet[2:4], uint16(len(attr)))
	binary.BigEndian.PutUint32(packet[4:8], magicCookie)
	copy(packet[8:20], txID[:])
	copy(packet[20:], attr)
	return packet
}

func cloneUDPTestAddr(addr *net.UDPAddr) *net.UDPAddr {
	if addr == nil {
		return nil
	}
	return &net.UDPAddr{IP: append(net.IP(nil), addr.IP...), Port: addr.Port, Zone: addr.Zone}
}

func cloneTCPTestAddr(addr *net.TCPAddr) *net.TCPAddr {
	if addr == nil {
		return nil
	}
	return &net.TCPAddr{IP: append(net.IP(nil), addr.IP...), Port: addr.Port, Zone: addr.Zone}
}
