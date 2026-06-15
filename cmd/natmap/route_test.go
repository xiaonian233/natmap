package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"testing"
	"time"
)

func TestResolveBindIPDefaultAllInterfaces(t *testing.T) {
	ip, err := resolveBindIP("")
	if err != nil {
		t.Fatalf("resolveBindIP failed: %v", err)
	}
	if !ip.IsUnspecified() {
		t.Fatalf("ip = %s, want unspecified", ip)
	}
}

func TestResolveBindIPExplicitIPv4(t *testing.T) {
	ip, err := resolveBindIP("192.168.1.20")
	if err != nil {
		t.Fatalf("resolveBindIP failed: %v", err)
	}
	if ip.String() != "192.168.1.20" {
		t.Fatalf("ip = %s, want 192.168.1.20", ip)
	}
}

func TestResolveBindIPRejectsInvalid(t *testing.T) {
	_, err := resolveBindIP("not-an-ip")
	if err == nil {
		t.Fatal("expected invalid bind error")
	}
	if !strings.Contains(err.Error(), "invalid bind IP") {
		t.Fatalf("error = %q, want invalid bind IP", err)
	}
}

func TestResolveBindIPRejectsIPv6(t *testing.T) {
	_, err := resolveBindIP("::1")
	if err == nil {
		t.Fatal("expected IPv4 bind error")
	}
	if !strings.Contains(err.Error(), "must be IPv4") {
		t.Fatalf("error = %q, want IPv4 error", err)
	}
}

func TestDefaultTargetIPForBindPrefersExplicitBind(t *testing.T) {
	target := defaultTargetIPForBind(net.IPv4(192, 168, 1, 20), net.IPv4(192, 0, 2, 10))
	if target.String() != "192.168.1.20" {
		t.Fatalf("target = %s, want explicit bind IP", target)
	}
}

func TestDefaultTargetIPForBindUsesInferredWhenBindUnspecified(t *testing.T) {
	target := defaultTargetIPForBind(net.IPv4zero, net.IPv4(192, 0, 2, 10))
	if target.String() != "192.0.2.10" {
		t.Fatalf("target = %s, want inferred IP", target)
	}
}

func TestResolveRouteAllowsUnspecifiedBindWithDefaultTarget(t *testing.T) {
	bind, target, err := resolveRoute(":0", net.IPv4(192, 0, 2, 10), 25565, false)
	if err != nil {
		t.Fatalf("resolveRoute failed: %v", err)
	}
	if bind.IP != nil && !bind.IP.IsUnspecified() {
		t.Fatalf("bind = %s, want unspecified", bind)
	}
	if target.String() != "192.0.2.10:25565" {
		t.Fatalf("target = %s, want 192.0.2.10:25565", target)
	}
}

func TestResolveTCPRouteAllowsUnspecifiedBindWithDefaultTarget(t *testing.T) {
	bind, target, err := resolveTCPRoute(":0", net.IPv4(192, 0, 2, 10), 25565, false)
	if err != nil {
		t.Fatalf("resolveTCPRoute failed: %v", err)
	}
	if bind.IP != nil && !bind.IP.IsUnspecified() {
		t.Fatalf("bind = %s, want unspecified", bind)
	}
	if target.String() != "192.0.2.10:25565" {
		t.Fatalf("target = %s, want 192.0.2.10:25565", target)
	}
}

func TestResolveRouteFromDefaultTargetIP(t *testing.T) {
	_, target, err := resolveRoute("192.0.2.10:0", net.IPv4(192, 0, 2, 10), 25565, false)
	if err != nil {
		t.Fatalf("resolveRoute failed: %v", err)
	}
	if target.String() != "192.0.2.10:25565" {
		t.Fatalf("target = %s, want 192.0.2.10:25565", target)
	}
}

func TestResolveTCPRouteFromDefaultTargetIP(t *testing.T) {
	_, target, err := resolveTCPRoute("192.0.2.10:0", net.IPv4(192, 0, 2, 10), 25565, false)
	if err != nil {
		t.Fatalf("resolveTCPRoute failed: %v", err)
	}
	if target.String() != "192.0.2.10:25565" {
		t.Fatalf("target = %s, want 192.0.2.10:25565", target)
	}
}

func TestResolveRouteRequiresTargetOutsideTestMode(t *testing.T) {
	_, _, err := resolveRoute(":0", net.IPv4zero, 0, false)
	if err == nil {
		t.Fatal("expected missing port error")
	}
	if !strings.Contains(err.Error(), "-p/--port") {
		t.Fatalf("error = %q, want mention of -p/--port", err)
	}
}

func TestResolveRouteAllowsTestModeWithoutTarget(t *testing.T) {
	_, target, err := resolveRoute(":0", net.IPv4zero, 0, true)
	if err != nil {
		t.Fatalf("resolveRoute failed: %v", err)
	}
	if target != nil {
		t.Fatalf("target = %s, want nil", target)
	}
}

func TestResolveTCPRouteAllowsTestModeWithoutTarget(t *testing.T) {
	_, target, err := resolveTCPRoute(":0", net.IPv4zero, 0, true)
	if err != nil {
		t.Fatalf("resolveTCPRoute failed: %v", err)
	}
	if target != nil {
		t.Fatalf("target = %s, want nil", target)
	}
}

func TestResolveTCPAddrListSkipsBadItems(t *testing.T) {
	addrs, err := resolveTCPAddrList("not a valid host name:80,1.1.1.1:80")
	if err != nil {
		t.Fatalf("resolveTCPAddrList failed: %v", err)
	}
	if len(addrs) != 1 {
		t.Fatalf("len(addrs) = %d, want 1", len(addrs))
	}
	if addrs[0].String() != "1.1.1.1:80" {
		t.Fatalf("addr = %s, want 1.1.1.1:80", addrs[0])
	}
}

func TestResolveUDPKeepaliveAddrListDefaultPort(t *testing.T) {
	addrs, err := resolveUDPKeepaliveAddrList("1.1.1.1")
	if err != nil {
		t.Fatalf("resolveUDPKeepaliveAddrList failed: %v", err)
	}
	if len(addrs) != 1 {
		t.Fatalf("len(addrs) = %d, want 1", len(addrs))
	}
	if addrs[0].String() != "1.1.1.1:53" {
		t.Fatalf("addr = %s, want 1.1.1.1:53", addrs[0])
	}
}

func TestLogStartupIsConcise(t *testing.T) {
	tests := []struct {
		name     string
		ports    []int
		testMode bool
		want     string
	}{
		{name: "run", ports: []int{25565}, want: "starting UDP and TCP mapping for port 25565\n"},
		{name: "multi port", ports: []int{25565, 19132}, want: "starting UDP and TCP mappings for ports 25565,19132\n"},
		{name: "test", testMode: true, want: "starting UDP and TCP test responders\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			logStartup(log.New(&buf, "", 0), tt.ports, tt.testMode)
			if got := buf.String(); got != tt.want {
				t.Fatalf("startup log = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCheckLocalTargetsOnlyWarnsWhenBothProtocolsAbsent(t *testing.T) {
	tcpListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp target: %v", err)
	}
	defer tcpListener.Close()

	port := tcpListener.Addr().(*net.TCPAddr).Port
	var buf bytes.Buffer
	checkLocalTargets(
		log.New(&buf, "", 0),
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port},
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port},
		false,
	)
	if got := buf.String(); got != "" {
		t.Fatalf("checkLocalTargets log = %q, want empty when tcp target is listening", got)
	}
}

func TestRetryBackoffCapsAndResets(t *testing.T) {
	backoff := newRetryBackoff(time.Second, 4*time.Second)
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
		if got := backoff.Next(); got != want {
			t.Fatalf("Next #%d = %s, want %s", i+1, got, want)
		}
	}
	backoff.Reset()
	if got := backoff.Next(); got != time.Second {
		t.Fatalf("Next after reset = %s, want 1s", got)
	}
}

func TestRunMapperLoopBacksOffWithoutRepeatingSameError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var logs bytes.Buffer
	logger := log.New(&logs, "", 0)
	attempts := 0
	delays := make([]time.Duration, 0, 3)
	now := time.Unix(0, 0)
	errBoom := errors.New("boom")

	runMapperLoopWithSleeper(
		ctx,
		logger,
		"udp",
		func() (mapperRunner, error) {
			return func(_ context.Context) error {
				attempts++
				return errBoom
			}, nil
		},
		func(_ context.Context, d time.Duration) bool {
			delays = append(delays, d)
			if len(delays) == 3 {
				cancel()
				return false
			}
			return true
		},
		func() time.Time {
			return now
		},
	)

	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	wantDelays := []time.Duration{mapperRetryInitial, 2 * mapperRetryInitial, 4 * mapperRetryInitial}
	for i, want := range wantDelays {
		if delays[i] != want {
			t.Fatalf("delay[%d] = %s, want %s", i, delays[i], want)
		}
	}
	if got := strings.Count(logs.String(), "udp unavailable"); got != 1 {
		t.Fatalf("restart log count = %d, want 1\n%s", got, logs.String())
	}
}

func TestRunMapperLoopResetsBackoffAfterStableRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var logs bytes.Buffer
	logger := log.New(&logs, "", 0)
	attempts := 0
	delays := make([]time.Duration, 0, 2)
	now := time.Unix(0, 0)

	runMapperLoopWithSleeper(
		ctx,
		logger,
		"tcp",
		func() (mapperRunner, error) {
			return func(_ context.Context) error {
				attempts++
				if attempts == 2 {
					now = now.Add(mapperStableAfter)
				}
				return fmt.Errorf("failure-%d", attempts)
			}, nil
		},
		func(_ context.Context, d time.Duration) bool {
			delays = append(delays, d)
			if len(delays) == 2 {
				cancel()
				return false
			}
			return true
		},
		func() time.Time {
			return now
		},
	)

	wantDelays := []time.Duration{mapperRetryInitial, mapperRetryInitial}
	for i, want := range wantDelays {
		if delays[i] != want {
			t.Fatalf("delay[%d] = %s, want %s", i, delays[i], want)
		}
	}
	if got := strings.Count(logs.String(), "tcp unavailable"); got != 2 {
		t.Fatalf("restart log count = %d, want 2\n%s", got, logs.String())
	}
}

func TestPortListSet(t *testing.T) {
	var ports portList
	for _, text := range []string{"25565", "19132"} {
		if err := ports.Set(text); err != nil {
			t.Fatalf("Set(%q) failed: %v", text, err)
		}
	}
	if got := ports.String(); got != "25565,19132" {
		t.Fatalf("ports = %q, want 25565,19132", got)
	}
}

func TestPortListSetRejectsDuplicate(t *testing.T) {
	var ports portList
	if err := ports.Set("25565"); err != nil {
		t.Fatalf("Set first port failed: %v", err)
	}
	err := ports.Set("25565")
	if err == nil {
		t.Fatal("expected duplicate port error")
	}
	if !strings.Contains(err.Error(), "duplicate port") {
		t.Fatalf("error = %q, want duplicate port", err)
	}
}

func TestParseServicePortRejectsInvalid(t *testing.T) {
	for _, text := range []string{"", "0", "-1", "65536", "abc"} {
		t.Run(text, func(t *testing.T) {
			_, err := parseServicePort(text)
			if err == nil {
				t.Fatal("expected invalid port error")
			}
		})
	}
}

func TestResolveRouteRejectsInvalidPort(t *testing.T) {
	for _, port := range []int{-1, 65536} {
		t.Run(fmt.Sprint(port), func(t *testing.T) {
			_, _, err := resolveRoute("192.0.2.10:0", net.IPv4(192, 0, 2, 10), port, false)
			if err == nil {
				t.Fatalf("expected invalid port error for %d", port)
			}
		})
	}
}

func TestNormalizeArgs(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantArgs []string
		wantMode commandMode
		wantErr  bool
	}{
		{name: "test command", args: []string{"test"}, wantArgs: []string{}, wantMode: commandTest},
		{name: "run command", args: []string{"run", "-p", "25565"}, wantArgs: []string{"-p", "25565"}},
		{name: "flags only", args: []string{"-p", "25565"}, wantArgs: []string{"-p", "25565"}},
		{name: "multiple ports", args: []string{"-p", "25565", "--port", "19132"}, wantArgs: []string{"-p", "25565", "--port", "19132"}},
		{name: "bind flags only", args: []string{"-b", "192.168.1.20", "-p", "25565"}, wantArgs: []string{"-b", "192.168.1.20", "-p", "25565"}},
		{name: "run bind command", args: []string{"run", "--bind", "192.168.1.20", "--port", "25565"}, wantArgs: []string{"--bind", "192.168.1.20", "--port", "25565"}},
		{name: "removed ping command", args: []string{"ping", "203.0.113.10:62031"}, wantErr: true},
		{name: "unknown command", args: []string{"serve"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotArgs, gotMode, err := normalizeArgs(tt.args)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeArgs failed: %v", err)
			}
			if gotMode != tt.wantMode {
				t.Fatalf("mode = %v, want %v", gotMode, tt.wantMode)
			}
			if strings.Join(gotArgs, "\x00") != strings.Join(tt.wantArgs, "\x00") {
				t.Fatalf("args = %#v, want %#v", gotArgs, tt.wantArgs)
			}
		})
	}
}
