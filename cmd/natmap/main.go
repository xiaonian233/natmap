package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"natmap/internal/routermap"
	"natmap/internal/tcpmap"
	"natmap/internal/udpmap"
	"natmap/internal/wancheck"
)

const version = "1.0.0"

const (
	mapperRetryInitial = 5 * time.Second
	mapperRetryMax     = 2 * time.Minute
	mapperStableAfter  = time.Minute

	defaultStatusInterval = 30 * time.Second
)

type commandMode int

const (
	commandRun commandMode = iota
	commandTest
)

var defaultUDPSTUNServers = []string{
	"stun.miwifi.com:3478",
	"stun.chat.bilibili.com:3478",
	"stun.hitv.com:3478",
	"stun.cdnbye.com:3478",
	"stun.douyucdn.cn:18000",
	"turn.cloudflare.com:3478",
	"stun.nextcloud.com:3478",
}

var defaultUDPKeepaliveServers = []string{
	"119.29.29.29:53",
	"223.5.5.5:53",
	"1.1.1.1:53",
}

var defaultTCPSTUNServers = []string{
	"turn.cloud-rtc.com:80",
	"turn.cloudflare.com:3478",
	"stun.nextcloud.com:3478",
	"stun.freeswitch.org:3478",
	"stun.telnyx.com:3478",
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "natmap: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("natmap", flag.ExitOnError)
	var ports portList
	fs.Var(&ports, "p", "local service port to expose; repeat for multiple ports")
	fs.Var(&ports, "port", "local service port to expose; repeat for multiple ports")
	bind := fs.String("b", "", "local IP to bind; default is all interfaces")
	fs.StringVar(bind, "bind", "", "local IP to bind; default is all interfaces")
	showVersion := fs.Bool("version", false, "print version and exit")
	statusInterval := fs.Duration("status", 0, "emit periodic status every interval (e.g. 30s); 0 disables")
	jsonStatus := fs.Bool("json", false, "emit status as JSON to stdout; implies --status 30s when --status is unset")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage:\n")
		fmt.Fprintf(fs.Output(), "  natmap -p 25565\n")
		fmt.Fprintf(fs.Output(), "  natmap -p 25565 -p 19132\n")
		fmt.Fprintf(fs.Output(), "  natmap -b 192.168.1.20 -p 25565\n")
		fmt.Fprintf(fs.Output(), "  natmap --port 25565\n")
		fmt.Fprintf(fs.Output(), "  natmap --bind 192.168.1.20 --port 25565\n")
		fmt.Fprintf(fs.Output(), "  natmap test\n")
		fmt.Fprintf(fs.Output(), "\n")
		fmt.Fprintf(fs.Output(), "The main command starts UDP and TCP NAT mappings for each local port.\n\n")
		fmt.Fprintf(fs.Output(), "Options:\n")
		fmt.Fprintf(fs.Output(), "  -p, --port int\n")
		fmt.Fprintf(fs.Output(), "    local service port to expose; repeat for multiple ports\n")
		fmt.Fprintf(fs.Output(), "  -b, --bind string\n")
		fmt.Fprintf(fs.Output(), "    local IP to bind; default is all interfaces\n")
		fmt.Fprintf(fs.Output(), "  --version\n")
		fmt.Fprintf(fs.Output(), "    print version and exit\n")
		fmt.Fprintf(fs.Output(), "  --status duration\n")
		fmt.Fprintf(fs.Output(), "    emit periodic status every interval (e.g. 30s); 0 disables\n")
		fmt.Fprintf(fs.Output(), "  --json\n")
		fmt.Fprintf(fs.Output(), "    emit status as JSON to stdout; implies --status 30s when --status is unset\n")
	}

	args, command, err := normalizeArgs(os.Args[1:])
	if err != nil {
		return err
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *showVersion {
		fmt.Printf("natmap %s %s/%s\n", version, runtime.GOOS, runtime.GOARCH)
		return nil
	}

	logger := log.New(os.Stderr, "", log.LstdFlags)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return runApp(ctx, appConfig{
		Ports:          []int(ports),
		Bind:           *bind,
		TestMode:       command == commandTest,
		StatusInterval: *statusInterval,
		JSONStatus:     *jsonStatus,
		Logger:         logger,
	})
}

type appConfig struct {
	Ports          []int
	Bind           string
	TestMode       bool
	StatusInterval time.Duration
	JSONStatus     bool
	Logger         *log.Logger
}

func runApp(ctx context.Context, cfg appConfig) error {
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	ports := cfg.Ports
	if cfg.TestMode {
		if len(ports) > 0 {
			return errors.New("test mode does not use -p/--port")
		}
		ports = []int{0}
	} else {
		if err := validatePorts(ports); err != nil {
			return err
		}
	}
	bindIP, err := resolveBindIP(cfg.Bind)
	if err != nil {
		return err
	}

	udpSTUN, err := resolveUDPAddrList("auto")
	if err != nil {
		return err
	}
	tcpSTUN, err := resolveTCPAddrList("auto")
	if err != nil {
		return err
	}

	udpKeepalives, err := resolveUDPKeepaliveAddrList("auto")
	if err != nil {
		return err
	}
	tcpKeepalives, err := resolveTCPAddrList("1.1.1.1:80,223.5.5.5:80,www.baidu.com:80")
	if err != nil {
		return fmt.Errorf("resolve tcp keepalive addresses: %w", err)
	}

	udpSourceIP := inferSourceIPFromUDPAddrs(udpSTUN)
	defaultTargetIP := defaultTargetIPForBind(bindIP, udpSourceIP)
	if !cfg.TestMode && !usableSourceIP(defaultTargetIP) {
		return errors.New("cannot determine local LAN IP for default target; check network route to STUN")
	}

	logStartup(cfg.Logger, ports, cfg.TestMode)

	statusInterval := resolveStatusInterval(cfg.StatusInterval, cfg.JSONStatus)
	var statusSink *syncWriter
	if statusInterval > 0 && cfg.JSONStatus {
		statusSink = newSyncWriter(os.Stdout)
	}

	for _, port := range ports {
		udpBind, udpTarget, err := resolveRoute(bindTextForIP(bindIP), defaultTargetIP, port, cfg.TestMode)
		if err != nil {
			return err
		}
		tcpBind, tcpTarget, err := resolveTCPRoute(bindTextForIP(bindIP), defaultTargetIP, port, cfg.TestMode)
		if err != nil {
			return err
		}
		checkLocalTargets(cfg.Logger, tcpTarget, udpTarget, cfg.TestMode)

		if !cfg.TestMode {
			go runRouterMapper(ctx, cfg.Logger, routermap.Config{
				LocalIP:       defaultTargetIP,
				Port:          port,
				Protocols:     []routermap.Protocol{routermap.ProtocolUDP, routermap.ProtocolTCP},
				LeaseDuration: time.Hour,
				Timeout:       2 * time.Second,
				Description:   "natmap",
				Logger:        cfg.Logger,
			})
		}

		udpStatus, tcpStatus := statusPrinters(cfg, statusInterval, statusSink)

		go runUDPMapper(ctx, cfg.Logger, protocolLabel("udp", port, cfg.TestMode), udpmap.Config{
			BindAddr:        udpBind,
			TargetAddr:      udpTarget,
			TestMode:        cfg.TestMode,
			STUNServers:     udpSTUN,
			KeepaliveAddrs:  udpKeepalives,
			Interval:        15 * time.Second,
			RecheckInterval: 5 * time.Minute,
			SessionTTL:      2 * time.Minute,
			MaxSessions:     1024,
			ProbeTimeout:    3 * time.Second,
			Diagnose:        true,
			StatusInterval:  statusInterval,
			OnStatus:        udpStatus,
			Logger:          cfg.Logger,
		})
		go runTCPMapper(ctx, cfg.Logger, protocolLabel("tcp", port, cfg.TestMode), tcpmap.Config{
			BindAddr:        tcpBind,
			TargetAddr:      tcpTarget,
			TestMode:        cfg.TestMode,
			STUNServers:     tcpSTUN,
			KeepaliveAddrs:  tcpKeepalives,
			Interval:        15 * time.Second,
			RecheckInterval: 5 * time.Minute,
			ProbeTimeout:    3 * time.Second,
			MaxConnections:  256,
			StatusInterval:  statusInterval,
			OnStatus:        tcpStatus,
			Logger:          cfg.Logger,
			OnReady:         tcpWANCheckOnReady(cfg.Logger, defaultTargetIP),
		})
	}

	<-ctx.Done()
	return nil
}

func runRouterMapper(ctx context.Context, logger *log.Logger, cfg routermap.Config) {
	if err := routermap.Run(ctx, cfg); err != nil {
		logger.Printf("router mapper config failed for port %d: %v", cfg.Port, err)
	}
}

func runUDPMapper(ctx context.Context, logger *log.Logger, label string, cfg udpmap.Config) {
	runMapperLoop(ctx, logger, label, func() (mapperRunner, error) {
		mapper, err := udpmap.New(cfg)
		if err != nil {
			return nil, err
		}
		return mapper.Run, nil
	})
}

func runTCPMapper(ctx context.Context, logger *log.Logger, label string, cfg tcpmap.Config) {
	runMapperLoop(ctx, logger, label, func() (mapperRunner, error) {
		mapper, err := tcpmap.New(cfg)
		if err != nil {
			return nil, err
		}
		return mapper.Run, nil
	})
}

func tcpWANCheckOnReady(logger *log.Logger, sourceIP net.IP) func(context.Context, tcpmap.Snapshot) {
	return func(ctx context.Context, snapshot tcpmap.Snapshot) {
		if snapshot.External == nil {
			return
		}
		external := &net.TCPAddr{
			IP:   cloneIP(snapshot.External.IP),
			Port: snapshot.External.Port,
			Zone: snapshot.External.Zone,
		}
		go func() {
			checkCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			result := wancheck.NewChecker(sourceIP, 6*time.Second).CheckTCP(checkCtx, external)
			logger.Printf("tcp wan: %s", formatTCPWANResult(external, result))
		}()
	}
}

func formatTCPWANResult(addr *net.TCPAddr, result wancheck.Result) string {
	target := "tcp://unknown"
	if addr != nil {
		target = "tcp://" + addr.String()
	}
	switch result.Status {
	case wancheck.StatusOpen:
		return fmt.Sprintf("%s open (%s)", target, result.Service)
	case wancheck.StatusClosed:
		return fmt.Sprintf("%s closed (%s)", target, result.Service)
	default:
		if result.Reason == wancheck.ReasonPublicIPMismatch && result.CheckedIP != nil {
			return fmt.Sprintf("%s unknown (%s saw %s)", target, result.Service, result.CheckedIP)
		}
		if result.Service != "" {
			return fmt.Sprintf("%s unknown (%s)", target, result.Service)
		}
		return fmt.Sprintf("%s unknown (checkers unavailable)", target)
	}
}

type mapperRunner func(context.Context) error

type mapperFactory func() (mapperRunner, error)

type mapperSleeper func(context.Context, time.Duration) bool

func runMapperLoop(ctx context.Context, logger *log.Logger, protocol string, factory mapperFactory) {
	runMapperLoopWithSleeper(ctx, logger, protocol, factory, sleepOrDone, time.Now)
}

func runMapperLoopWithSleeper(
	ctx context.Context,
	logger *log.Logger,
	protocol string,
	factory mapperFactory,
	sleeper mapperSleeper,
	now func() time.Time,
) {
	backoff := newRetryBackoff(mapperRetryInitial, mapperRetryMax)
	lastMessage := ""
	for {
		runner, err := factory()
		if err != nil {
			logger.Printf("%s mapper config failed: %v", protocol, err)
			return
		}

		started := now()
		err = runner(ctx)
		if ctx.Err() != nil {
			return
		}
		if now().Sub(started) >= mapperStableAfter {
			backoff.Reset()
			lastMessage = ""
		}

		delay := backoff.Next()
		message := "exited cleanly"
		if err != nil {
			message = err.Error()
		}
		if message != lastMessage {
			logMapperRestart(logger, protocol, err, delay)
			lastMessage = message
		}
		if !sleeper(ctx, delay) {
			return
		}
	}
}

func logMapperRestart(logger *log.Logger, protocol string, err error, delay time.Duration) {
	if err == nil {
		logger.Printf("%s mapper exited; retrying in %s", protocol, delay.Round(time.Second))
		return
	}
	logger.Printf("%s unavailable: %v; retrying in %s, then quietly with backoff", protocol, err, delay.Round(time.Second))
}

type retryBackoff struct {
	initial time.Duration
	max     time.Duration
	next    time.Duration
}

func newRetryBackoff(initial, max time.Duration) retryBackoff {
	if initial <= 0 {
		initial = time.Second
	}
	if max < initial {
		max = initial
	}
	return retryBackoff{
		initial: initial,
		max:     max,
		next:    initial,
	}
}

func (b *retryBackoff) Next() time.Duration {
	delay := b.next
	if delay <= 0 {
		delay = b.initial
	}
	next := delay * 2
	if next < delay || next > b.max {
		next = b.max
	}
	b.next = next
	return delay
}

func (b *retryBackoff) Reset() {
	b.next = b.initial
}

func sleepOrDone(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func logStartup(logger *log.Logger, ports []int, testMode bool) {
	if testMode {
		logger.Printf("starting UDP and TCP test responders")
		return
	}
	if len(ports) == 1 {
		logger.Printf("starting UDP and TCP mapping for port %d", ports[0])
		return
	}
	logger.Printf("starting UDP and TCP mappings for ports %s", formatPorts(ports))
}

func checkLocalTargets(logger *log.Logger, tcpTarget *net.TCPAddr, udpTarget *net.UDPAddr, testMode bool) {
	if testMode || tcpTarget == nil || udpTarget == nil {
		return
	}
	conn, err := net.DialTimeout("tcp4", tcpTarget.String(), 800*time.Millisecond)
	tcpListening := err == nil
	if conn != nil {
		if closeErr := conn.Close(); closeErr != nil {
			logger.Printf("close tcp target health probe: %v", closeErr)
		}
	}

	// If we cannot bind the UDP target ourselves, something else already holds
	// the port, which we treat as the local service listening on it.
	udpConn, err := net.ListenUDP("udp4", udpTarget)
	udpInUse := err != nil
	if err == nil {
		if closeErr := udpConn.Close(); closeErr != nil {
			logger.Printf("close udp target health probe: %v", closeErr)
		}
	}
	if !tcpListening && !udpInUse {
		logger.Printf("local port %d is not listening yet; continuing", tcpTarget.Port)
	}
}

func normalizeArgs(args []string) ([]string, commandMode, error) {
	if len(args) == 0 {
		return args, commandRun, nil
	}
	switch args[0] {
	case "test":
		return args[1:], commandTest, nil
	case "run":
		return args[1:], commandRun, nil
	default:
		if strings.HasPrefix(args[0], "-") {
			return args, commandRun, nil
		}
		return nil, commandRun, fmt.Errorf("unknown command %q", args[0])
	}
}

func bindTextForIP(ip net.IP) string {
	if ip == nil || ip.IsUnspecified() {
		return ":0"
	}
	return net.JoinHostPort(ip.String(), "0")
}

type portList []int

func (p *portList) String() string {
	if p == nil {
		return ""
	}
	return formatPorts([]int(*p))
}

func (p *portList) Set(text string) error {
	port, err := parseServicePort(text)
	if err != nil {
		return err
	}
	for _, existing := range *p {
		if existing == port {
			return fmt.Errorf("duplicate port %d", port)
		}
	}
	*p = append(*p, port)
	return nil
}

func parseServicePort(text string) (int, error) {
	text = strings.TrimSpace(text)
	port, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("invalid port %q", text)
	}
	if port <= 0 || port > 65535 {
		return 0, fmt.Errorf("invalid port %d", port)
	}
	return port, nil
}

func validatePorts(ports []int) error {
	if len(ports) == 0 {
		return errors.New("-p/--port is required")
	}
	seen := make(map[int]struct{}, len(ports))
	for _, port := range ports {
		if port <= 0 || port > 65535 {
			return fmt.Errorf("invalid port %d", port)
		}
		if _, ok := seen[port]; ok {
			return fmt.Errorf("duplicate port %d", port)
		}
		seen[port] = struct{}{}
	}
	return nil
}

func formatPorts(ports []int) string {
	parts := make([]string, 0, len(ports))
	for _, port := range ports {
		parts = append(parts, strconv.Itoa(port))
	}
	return strings.Join(parts, ",")
}

func protocolLabel(protocol string, port int, testMode bool) string {
	if testMode {
		return protocol
	}
	return fmt.Sprintf("%s/%d", protocol, port)
}

func resolveBindIP(text string) (net.IP, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return net.IPv4zero, nil
	}
	ip := net.ParseIP(text)
	if ip == nil {
		return nil, fmt.Errorf("invalid bind IP %q", text)
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return nil, fmt.Errorf("bind IP %q must be IPv4", text)
	}
	return cloneIP(ip4), nil
}

func defaultTargetIPForBind(bindIP, inferred net.IP) net.IP {
	if usableSourceIP(bindIP) {
		return cloneIP(bindIP)
	}
	return cloneIP(inferred)
}

func usableSourceIP(ip net.IP) bool {
	return ip != nil && !ip.IsUnspecified()
}

func inferSourceIPFromUDPAddrs(addrs []*net.UDPAddr) net.IP {
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		conn, err := net.DialUDP("udp4", nil, addr)
		if err != nil {
			continue
		}
		local, ok := conn.LocalAddr().(*net.UDPAddr)
		if closeErr := conn.Close(); closeErr != nil {
			fmt.Fprintf(os.Stderr, "close udp source probe: %v\n", closeErr)
		}
		if ok && local.IP != nil && !local.IP.IsUnspecified() {
			return cloneIP(local.IP)
		}
	}
	return net.IPv4zero
}

func resolveUDPAddrList(text string) ([]*net.UDPAddr, error) {
	return resolveUDPAddrListWithDefault(text, defaultUDPSTUNServers, "3478", "STUN")
}

func resolveUDPKeepaliveAddrList(text string) ([]*net.UDPAddr, error) {
	return resolveUDPAddrListWithDefault(text, defaultUDPKeepaliveServers, "53", "UDP keep-alive")
}

func resolveUDPAddrListWithDefault(text string, defaults []string, defaultPort string, label string) ([]*net.UDPAddr, error) {
	text = strings.TrimSpace(text)
	if text == "" || text == "auto" {
		text = strings.Join(defaults, ",")
	}
	parts := strings.Split(text, ",")
	addrs := make([]*net.UDPAddr, 0, len(parts))
	failures := make([]string, 0)
	for _, part := range parts {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if !strings.Contains(item, ":") {
			item += ":" + defaultPort
		}
		addr, err := net.ResolveUDPAddr("udp4", item)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", item, err))
			continue
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		if len(failures) > 0 {
			return nil, fmt.Errorf("no usable %s addresses configured; failures: %s", label, strings.Join(failures, "; "))
		}
		return nil, fmt.Errorf("no usable %s addresses configured", label)
	}
	return addrs, nil
}

func resolveTCPAddrList(text string) ([]*net.TCPAddr, error) {
	text = strings.TrimSpace(text)
	if text == "" || text == "auto" {
		text = strings.Join(defaultTCPSTUNServers, ",")
	}
	parts := strings.Split(text, ",")
	addrs := make([]*net.TCPAddr, 0, len(parts))
	failures := make([]string, 0)
	for _, part := range parts {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if !strings.Contains(item, ":") {
			item += ":3478"
		}
		addr, err := net.ResolveTCPAddr("tcp4", item)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", item, err))
			continue
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		if len(failures) > 0 {
			return nil, fmt.Errorf("no usable TCP addresses configured; failures: %s", strings.Join(failures, "; "))
		}
		return nil, errors.New("no usable TCP STUN servers configured")
	}
	return addrs, nil
}

func resolveRoute(bindText string, defaultTargetIP net.IP, port int, testMode bool) (*net.UDPAddr, *net.UDPAddr, error) {
	bindAddr, err := net.ResolveUDPAddr("udp4", bindText)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve bind address %q: %w", bindText, err)
	}

	if port < 0 || port > 65535 {
		return nil, nil, fmt.Errorf("invalid port %d", port)
	}
	if port == 0 {
		if testMode {
			return bindAddr, nil, nil
		}
		return nil, nil, errors.New("-p/--port is required")
	}
	if !usableSourceIP(defaultTargetIP) {
		return nil, nil, errors.New("cannot determine local LAN IP for default target; check network route to STUN")
	}
	return bindAddr, &net.UDPAddr{IP: cloneIP(defaultTargetIP), Port: port}, nil
}

func resolveTCPRoute(bindText string, defaultTargetIP net.IP, port int, testMode bool) (*net.TCPAddr, *net.TCPAddr, error) {
	bindAddr, err := net.ResolveTCPAddr("tcp4", bindText)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve tcp bind address %q: %w", bindText, err)
	}

	if port < 0 || port > 65535 {
		return nil, nil, fmt.Errorf("invalid port %d", port)
	}
	if port == 0 {
		if testMode {
			return bindAddr, nil, nil
		}
		return nil, nil, errors.New("-p/--port is required unless test mode is set")
	}
	if !usableSourceIP(defaultTargetIP) {
		return nil, nil, errors.New("cannot determine local LAN IP for default target; check network route to STUN")
	}
	return bindAddr, &net.TCPAddr{IP: cloneIP(defaultTargetIP), Port: port}, nil
}

func cloneIP(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	out := make(net.IP, len(ip))
	copy(out, ip)
	return out
}

type statusEvent struct {
	Type             string       `json:"type"`
	Time             string       `json:"time"`
	Protocol         string       `json:"protocol"`
	External         string       `json:"external"`
	Local            string       `json:"local"`
	Target           string       `json:"target"`
	STUNServer       string       `json:"stun_server"`
	NAT              natStatus    `json:"nat"`
	Sessions         sessionStats `json:"sessions"`
	Traffic          trafficStats `json:"traffic"`
	KeepalivesSent   uint64       `json:"keepalives_sent"`
	MappingChecks    uint64       `json:"mapping_checks"`
	MappingChanges   uint64       `json:"mapping_changes"`
	UptimeSeconds    int64        `json:"uptime_seconds"`
	IdleSeconds      *int64       `json:"idle_seconds"`
	LastActivityTime string       `json:"last_activity_time,omitempty"`
}

type natStatus struct {
	Enabled        bool   `json:"enabled"`
	Confidence     string `json:"confidence"`
	Reachable      int    `json:"reachable"`
	Failed         int    `json:"failed"`
	UniqueMappings int    `json:"unique_mappings"`
	Stable         bool   `json:"stable"`
	Summary        string `json:"summary,omitempty"`
}

type sessionStats struct {
	Active  int    `json:"active"`
	Max     int    `json:"max"`
	Dropped uint64 `json:"dropped_packets"`
}

type trafficStats struct {
	PacketsIn  uint64 `json:"packets_in"`
	BytesIn    uint64 `json:"bytes_in"`
	PacketsOut uint64 `json:"packets_out"`
	BytesOut   uint64 `json:"bytes_out"`
}

func resolveStatusInterval(interval time.Duration, jsonStatus bool) time.Duration {
	if interval > 0 {
		return interval
	}
	if jsonStatus {
		return defaultStatusInterval
	}
	return 0
}

func statusPrinters(cfg appConfig, interval time.Duration, sink *syncWriter) (func(context.Context, udpmap.Snapshot), func(context.Context, tcpmap.Snapshot)) {
	if interval <= 0 {
		return nil, nil
	}
	if cfg.JSONStatus {
		return jsonStatusPrinter(sink), jsonTCPStatusPrinter(sink)
	}
	return textStatusPrinter(cfg.Logger), textTCPStatusPrinter(cfg.Logger)
}

// syncWriter serializes concurrent writes so JSON status lines from multiple
// per-port mappers never interleave on a shared stream. json.Encoder.Encode
// emits each value in a single Write, so locking per Write keeps whole lines
// intact.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func newSyncWriter(w io.Writer) *syncWriter {
	return &syncWriter{w: w}
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func textStatusPrinter(logger *log.Logger) func(context.Context, udpmap.Snapshot) {
	return func(_ context.Context, s udpmap.Snapshot) {
		logger.Printf(
			"udp status: external=%s local=%s target=%s stun=%s nat=%s sessions=%d/%d dropped=%d in=%dpkts/%s out=%dpkts/%s keepalive=%d checks=%d changes=%d uptime=%s idle=%s",
			formatUDPAddr(s.External),
			formatUDPAddr(s.Local),
			formatTarget(s),
			formatUDPAddr(s.STUNServer),
			formatDiagnosis(s.Diagnosis),
			s.Sessions,
			s.MaxSessions,
			s.DroppedPackets,
			s.PacketsFromClients,
			formatBytes(s.BytesFromClients),
			s.PacketsToClients,
			formatBytes(s.BytesToClients),
			s.KeepalivesSent,
			s.MappingChecks,
			s.MappingChanges,
			time.Since(s.StartedAt).Round(time.Second),
			formatIdle(s.LastActivity),
		)
	}
}

func textTCPStatusPrinter(logger *log.Logger) func(context.Context, tcpmap.Snapshot) {
	return func(_ context.Context, s tcpmap.Snapshot) {
		logger.Printf(
			"tcp status: external=%s local=%s target=%s stun=%s conns=%d/%d dropped=%d in=%s out=%s keepalive=%d checks=%d changes=%d uptime=%s idle=%s",
			formatTCPAddr(s.External),
			formatTCPAddr(s.Local),
			formatTCPTarget(s),
			formatTCPAddr(s.STUNServer),
			s.Connections,
			s.MaxConnections,
			s.DroppedConns,
			formatBytes(s.BytesFromClients),
			formatBytes(s.BytesToClients),
			s.KeepalivesSent,
			s.MappingChecks,
			s.MappingChanges,
			time.Since(s.StartedAt).Round(time.Second),
			formatIdle(s.LastActivity),
		)
	}
}

func jsonStatusPrinter(out io.Writer) func(context.Context, udpmap.Snapshot) {
	encoder := json.NewEncoder(out)
	return func(_ context.Context, s udpmap.Snapshot) {
		if err := encoder.Encode(snapshotEvent(s)); err != nil {
			fmt.Fprintf(os.Stderr, "status json encode failed: %v\n", err)
		}
	}
}

func jsonTCPStatusPrinter(out io.Writer) func(context.Context, tcpmap.Snapshot) {
	encoder := json.NewEncoder(out)
	return func(_ context.Context, s tcpmap.Snapshot) {
		if err := encoder.Encode(tcpSnapshotEvent(s)); err != nil {
			fmt.Fprintf(os.Stderr, "tcp status json encode failed: %v\n", err)
		}
	}
}

func snapshotEvent(s udpmap.Snapshot) statusEvent {
	now := time.Now()
	event := statusEvent{
		Type:           "status",
		Time:           now.Format(time.RFC3339),
		Protocol:       "udp",
		External:       formatJSONAddr(s.External),
		Local:          formatJSONAddr(s.Local),
		Target:         formatJSONTarget(s),
		STUNServer:     formatJSONAddr(s.STUNServer),
		NAT:            natStatusFromDiagnosis(s.Diagnosis),
		Sessions:       sessionStats{Active: s.Sessions, Max: s.MaxSessions, Dropped: s.DroppedPackets},
		Traffic:        trafficStats{PacketsIn: s.PacketsFromClients, BytesIn: s.BytesFromClients, PacketsOut: s.PacketsToClients, BytesOut: s.BytesToClients},
		KeepalivesSent: s.KeepalivesSent,
		MappingChecks:  s.MappingChecks,
		MappingChanges: s.MappingChanges,
		UptimeSeconds:  int64(now.Sub(s.StartedAt).Round(time.Second).Seconds()),
	}
	if !s.LastActivity.IsZero() {
		idle := int64(now.Sub(s.LastActivity).Round(time.Second).Seconds())
		event.IdleSeconds = &idle
		event.LastActivityTime = s.LastActivity.Format(time.RFC3339)
	}
	return event
}

func tcpSnapshotEvent(s tcpmap.Snapshot) statusEvent {
	now := time.Now()
	event := statusEvent{
		Type:           "status",
		Time:           now.Format(time.RFC3339),
		Protocol:       "tcp",
		External:       formatJSONTCPAddr(s.External),
		Local:          formatJSONTCPAddr(s.Local),
		Target:         formatJSONTCPTarget(s),
		STUNServer:     formatJSONTCPAddr(s.STUNServer),
		Sessions:       sessionStats{Active: s.Connections, Max: s.MaxConnections, Dropped: s.DroppedConns},
		Traffic:        trafficStats{BytesIn: s.BytesFromClients, BytesOut: s.BytesToClients},
		KeepalivesSent: s.KeepalivesSent,
		MappingChecks:  s.MappingChecks,
		MappingChanges: s.MappingChanges,
		UptimeSeconds:  int64(now.Sub(s.StartedAt).Round(time.Second).Seconds()),
	}
	if !s.LastActivity.IsZero() {
		idle := int64(now.Sub(s.LastActivity).Round(time.Second).Seconds())
		event.IdleSeconds = &idle
		event.LastActivityTime = s.LastActivity.Format(time.RFC3339)
	}
	return event
}

func natStatusFromDiagnosis(diag udpmap.Diagnosis) natStatus {
	return natStatus{
		Enabled:        diag.Enabled,
		Confidence:     diag.Confidence,
		Reachable:      diag.Reachable,
		Failed:         diag.Failed,
		UniqueMappings: diag.UniqueMappings,
		Stable:         diag.Stable,
		Summary:        diag.Summary,
	}
}

func formatTarget(s udpmap.Snapshot) string {
	if s.TestMode {
		return "test"
	}
	return formatUDPAddr(s.Target)
}

func formatDiagnosis(diag udpmap.Diagnosis) string {
	if !diag.Enabled {
		return "off"
	}
	if diag.Reachable == 0 {
		return diag.Confidence + "/0ok"
	}
	return fmt.Sprintf("%s/%dmap/%dok", diag.Confidence, diag.UniqueMappings, diag.Reachable)
}

func formatJSONTarget(s udpmap.Snapshot) string {
	if s.TestMode {
		return "test"
	}
	return formatJSONAddr(s.Target)
}

func formatJSONAddr(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

func formatJSONTCPAddr(addr *net.TCPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

func formatUDPAddr(addr *net.UDPAddr) string {
	if addr == nil {
		return "-"
	}
	return "udp://" + addr.String()
}

func formatTCPAddr(addr *net.TCPAddr) string {
	if addr == nil {
		return "-"
	}
	return "tcp://" + addr.String()
}

func formatTCPTarget(s tcpmap.Snapshot) string {
	if s.TestMode {
		return "test"
	}
	return formatTCPAddr(s.Target)
}

func formatJSONTCPTarget(s tcpmap.Snapshot) string {
	if s.TestMode {
		return "test"
	}
	return formatJSONTCPAddr(s.Target)
}

func formatIdle(last time.Time) string {
	if last.IsZero() {
		return "none"
	}
	return time.Since(last).Round(time.Second).String()
}

func formatBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}

	value := float64(n)
	for _, suffix := range []string{"KiB", "MiB", "GiB", "TiB"} {
		value /= unit
		if value < unit {
			return fmt.Sprintf("%.1f%s", value, suffix)
		}
	}
	return fmt.Sprintf("%.1fPiB", value/unit)
}
