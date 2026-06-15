// Package tcpmap keeps a TCP NAT mapping warm and proxies inbound TCP
// connections to a local TCP service.
package tcpmap

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"natmap/internal/stun"
)

const (
	defaultBufferSize = 32 * 1024
	defaultMaxConns   = 256
)

var errConnectionLimit = errors.New("tcp connection limit reached")

// Logger is the minimal logging contract used by Mapper.
type Logger interface {
	Printf(format string, args ...any)
}

// Mapping describes the current local-to-public TCP NAT mapping.
type Mapping struct {
	Local    *net.TCPAddr
	External *net.TCPAddr
}

// Snapshot is a point-in-time copy of mapper status for CLI reporting.
type Snapshot struct {
	StartedAt        time.Time
	Local            *net.TCPAddr
	Target           *net.TCPAddr
	External         *net.TCPAddr
	STUNServer       *net.TCPAddr
	TestMode         bool
	Connections      int
	MaxConnections   int
	DroppedConns     uint64
	BytesFromClients uint64
	BytesToClients   uint64
	KeepalivesSent   uint64
	MappingChecks    uint64
	MappingChanges   uint64
	LastActivity     time.Time
}

// Config controls a TCP NAT mapping and proxy instance.
type Config struct {
	BindAddr        *net.TCPAddr
	TargetAddr      *net.TCPAddr
	TestMode        bool
	STUNServers     []*net.TCPAddr
	KeepaliveAddrs  []*net.TCPAddr
	Interval        time.Duration
	RecheckInterval time.Duration
	ProbeTimeout    time.Duration
	MaxConnections  int
	BufferSize      int
	Logger          Logger
	OnMapping       func(context.Context, Mapping) error
	OnReady         func(context.Context, Snapshot)
	StatusInterval  time.Duration
	OnStatus        func(context.Context, Snapshot)
}

// Mapper owns the public TCP listener and the NAT mapping lifecycle.
type Mapper struct {
	cfg Config
	log Logger

	startedAt time.Time
	listener  *net.TCPListener
	keepalive *net.TCPConn

	mu       sync.Mutex
	active   map[*tcpPair]struct{}
	mapping  *net.TCPAddr
	stun     stunState
	knownLoc *net.TCPAddr
	keepIdx  int

	droppedConns     atomic.Uint64
	bytesFromClients atomic.Uint64
	bytesToClients   atomic.Uint64
	keepalivesSent   atomic.Uint64
	mappingChecks    atomic.Uint64
	mappingChanges   atomic.Uint64
	lastActivity     atomic.Int64
	targetDown       atomic.Bool
}

type stunState struct {
	index  int
	server *net.TCPAddr
}

type stunCandidate struct {
	index int
	addr  *net.TCPAddr
}

type tcpPair struct {
	inbound *net.TCPConn
	target  *net.TCPConn
}

// New creates a Mapper with validated defaults.
func New(cfg Config) (*Mapper, error) {
	if cfg.BindAddr == nil {
		return nil, errors.New("bind address is required")
	}
	if cfg.TargetAddr == nil && !cfg.TestMode {
		return nil, errors.New("target address is required unless test mode is enabled")
	}
	if len(cfg.STUNServers) == 0 {
		return nil, errors.New("at least one STUN server is required")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 15 * time.Second
	}
	if cfg.RecheckInterval <= 0 {
		cfg.RecheckInterval = 5 * time.Minute
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 3 * time.Second
	}
	if cfg.MaxConnections < 0 {
		return nil, errors.New("max connections cannot be negative")
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = defaultMaxConns
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultBufferSize
	}
	if cfg.Logger == nil {
		cfg.Logger = noopLogger{}
	}

	return &Mapper{
		cfg:       cfg,
		log:       cfg.Logger,
		startedAt: time.Now(),
		active:    make(map[*tcpPair]struct{}),
	}, nil
}

// Run starts the mapper and blocks until ctx is canceled or a fatal startup
// error occurs.
func (m *Mapper) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := m.refreshMappingWithLog(runCtx, "initial", false); err != nil {
		return err
	}

	keepaliveState := failureState{}
	if err := m.sendKeepalive(runCtx); err != nil {
		keepaliveState.noteFailure(m.log, "tcp keep-alive failed", err)
	}
	m.recheckMapping(runCtx, "post-keepalive", false, &keepaliveState, failureStateLog{
		Failure:  "post-keepalive mapping check failed",
		Restored: "",
	}, &failureState{})

	listener, err := listenTCP(runCtx, m.cfg.BindAddr)
	if err != nil {
		m.closeKeepalive()
		listener, err = listenTCP(runCtx, m.cfg.BindAddr)
		if err != nil {
			return fmt.Errorf("listen tcp %s: %w", m.cfg.BindAddr, err)
		}
	}
	m.setListener(listener)
	defer func() {
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close tcp listener: %v", closeErr)
		}
		m.closeKeepalive()
		m.closeConnections()
		m.setListener(nil)
	}()

	go func() {
		<-runCtx.Done()
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close tcp listener after context cancellation: %v", closeErr)
		}
		m.closeKeepalive()
	}()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.acceptLoop(runCtx, listener)
	}()
	defer wg.Wait()

	m.logRoute()
	if m.cfg.OnReady != nil {
		m.cfg.OnReady(runCtx, m.Snapshot())
	}
	if m.cfg.OnStatus != nil && m.cfg.StatusInterval > 0 {
		m.cfg.OnStatus(runCtx, m.Snapshot())
	}
	m.controlLoop(runCtx, keepaliveState, failureState{})
	return nil
}

func (m *Mapper) controlLoop(ctx context.Context, keepaliveState failureState, recheckState failureState) {
	keepTicker := time.NewTicker(m.cfg.Interval)
	defer keepTicker.Stop()

	recheckTicker := time.NewTicker(m.cfg.RecheckInterval)
	defer recheckTicker.Stop()

	var statusC <-chan time.Time
	var statusTicker *time.Ticker
	if m.cfg.OnStatus != nil && m.cfg.StatusInterval > 0 {
		statusTicker = time.NewTicker(m.cfg.StatusInterval)
		defer statusTicker.Stop()
		statusC = statusTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-keepTicker.C:
			err := m.sendKeepalive(ctx)
			if err != nil {
				keepaliveState.noteFailure(m.log, "tcp keep-alive failed", err)
			} else {
				keepaliveState.noteRestored(m.log, "tcp keep-alive restored")
			}
		case <-recheckTicker.C:
			m.recheckMapping(ctx, "recheck", true, &keepaliveState, failureStateLog{
				Failure:  "mapping recheck failed",
				Restored: "mapping recheck restored",
			}, &recheckState)
		case <-statusC:
			m.cfg.OnStatus(ctx, m.Snapshot())
		}
	}
}

type failureStateLog struct {
	Failure  string
	Restored string
}

func (m *Mapper) recheckMapping(
	ctx context.Context,
	reason string,
	logChange bool,
	keepaliveState *failureState,
	recheckLog failureStateLog,
	recheckState *failureState,
) {
	m.closeKeepalive()
	err := m.refreshMappingWithLog(ctx, reason, logChange)
	if err != nil {
		recheckState.noteFailure(m.log, recheckLog.Failure, err)
	} else {
		recheckState.noteRestored(m.log, recheckLog.Restored)
	}
	keepErr := m.sendKeepalive(ctx)
	if keepErr != nil {
		keepaliveState.noteFailure(m.log, "tcp keep-alive failed", keepErr)
	} else {
		keepaliveState.noteRestored(m.log, "tcp keep-alive restored")
	}
}

func (m *Mapper) refreshMappingWithLog(ctx context.Context, reason string, logChange bool) error {
	m.mappingChecks.Add(1)
	local, external, err := m.probeMapping(ctx)
	if err != nil {
		return fmt.Errorf("probe tcp mapping: %w", err)
	}

	m.useDiscoveredLocalPort(local)
	changed := m.setMapping(local, external)
	if changed {
		m.mappingChanges.Add(1)
		if logChange {
			m.logMappingChange(local, external)
		}
		if m.cfg.OnMapping != nil {
			if err := m.cfg.OnMapping(ctx, Mapping{
				Local:    cloneTCPAddr(local),
				External: cloneTCPAddr(external),
			}); err != nil {
				m.log.Printf("mapping notification failed: %v", err)
			}
		}
	}
	return nil
}

// useDiscoveredLocalPort pins the listener to the local port discovered by the
// first STUN probe so the public listener reuses the same source port the NAT
// already mapped. It only writes cfg.BindAddr while the port is still ephemeral,
// which happens on the first probe in Run's goroutine before the accept and
// control loops start reading cfg.BindAddr, so no locking is required.
func (m *Mapper) useDiscoveredLocalPort(local *net.TCPAddr) {
	if local == nil || m.cfg.BindAddr == nil || m.cfg.BindAddr.Port != 0 {
		return
	}
	m.cfg.BindAddr = &net.TCPAddr{
		IP:   cloneIP(m.cfg.BindAddr.IP),
		Port: local.Port,
		Zone: m.cfg.BindAddr.Zone,
	}
}

func (m *Mapper) probeMapping(ctx context.Context) (*net.TCPAddr, *net.TCPAddr, error) {
	var lastErr error
	failures := 0
	for _, server := range m.orderedSTUNServers() {
		local, external, err := m.probeServer(ctx, server.addr)
		if err == nil {
			m.setSTUNServer(server)
			return local, external, nil
		}
		lastErr = err
		failures++
	}
	return nil, nil, fmt.Errorf("all %d TCP STUN servers failed; last error: %w", failures, lastErr)
}

func (m *Mapper) orderedSTUNServers() []stunCandidate {
	m.mu.Lock()
	start := m.stun.index
	m.mu.Unlock()

	count := len(m.cfg.STUNServers)
	servers := make([]stunCandidate, 0, count)
	for offset := 0; offset < count; offset++ {
		index := (start + offset) % count
		servers = append(servers, stunCandidate{
			index: index,
			addr:  m.cfg.STUNServers[index],
		})
	}
	return servers
}

func (m *Mapper) setSTUNServer(server stunCandidate) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stun = stunState{
		index:  server.index,
		server: cloneTCPAddr(server.addr),
	}
}

func (m *Mapper) probeServer(ctx context.Context, server *net.TCPAddr) (*net.TCPAddr, *net.TCPAddr, error) {
	txID, err := stun.NewTransactionID()
	if err != nil {
		return nil, nil, err
	}

	conn, err := dialTCP(ctx, m.cfg.BindAddr, server, m.cfg.ProbeTimeout)
	if err != nil {
		return nil, nil, fmt.Errorf("dial tcp stun %s from %s: %w", server, m.cfg.BindAddr, err)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close tcp stun connection: %v", closeErr)
		}
	}()

	if err := conn.SetDeadline(time.Now().Add(m.cfg.ProbeTimeout)); err != nil {
		return nil, nil, fmt.Errorf("set tcp stun deadline: %w", err)
	}
	if _, err := conn.Write(stun.BuildBindingRequest(txID)); err != nil {
		return nil, nil, fmt.Errorf("send tcp stun binding request to %s: %w", server, err)
	}

	packet, err := readSTUNMessage(conn)
	if err != nil {
		return nil, nil, fmt.Errorf("read tcp stun response from %s: %w", server, err)
	}
	externalUDP, err := stun.ParseMappedAddress(packet, txID)
	if err != nil {
		return nil, nil, fmt.Errorf("parse tcp stun response from %s: %w", server, err)
	}
	local, ok := conn.LocalAddr().(*net.TCPAddr)
	if !ok {
		return nil, nil, fmt.Errorf("unexpected local address type %T", conn.LocalAddr())
	}
	external := &net.TCPAddr{IP: cloneIP(externalUDP.IP), Port: externalUDP.Port}
	return cloneTCPAddr(local), external, nil
}

func (m *Mapper) setMapping(local, external *net.TCPAddr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := !sameAddr(m.mapping, external) || !sameAddr(m.knownLoc, local)
	m.mapping = cloneTCPAddr(external)
	m.knownLoc = cloneTCPAddr(local)
	return changed
}

func (m *Mapper) setListener(listener *net.TCPListener) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listener = listener
}

func (m *Mapper) logRoute() {
	snapshot := m.Snapshot()
	if m.cfg.TestMode {
		m.log.Printf("tcp ready: http://%s/ (test)", snapshot.External)
		return
	}
	m.log.Printf("tcp ready: tcp://%s -> tcp://%s (local tcp://%s)", snapshot.External, m.cfg.TargetAddr, snapshot.Local)
}

func (m *Mapper) logMappingChange(local, external *net.TCPAddr) {
	if m.cfg.TestMode {
		m.log.Printf("tcp changed: tcp://%s (test)", external)
		return
	}
	m.log.Printf("tcp changed: tcp://%s -> tcp://%s (local tcp://%s)", external, m.cfg.TargetAddr, local)
}

// Snapshot returns a concurrency-safe copy of the current mapper status.
func (m *Mapper) Snapshot() Snapshot {
	m.mu.Lock()
	listener := m.listener
	external := cloneTCPAddr(m.mapping)
	stunServer := cloneTCPAddr(m.stun.server)
	knownLocal := cloneTCPAddr(m.knownLoc)
	active := len(m.active)
	m.mu.Unlock()

	local := knownLocal
	if listener != nil {
		if addr, ok := listener.Addr().(*net.TCPAddr); ok {
			local = cloneTCPAddr(addr)
		}
	}

	var lastActivity time.Time
	if last := m.lastActivity.Load(); last > 0 {
		lastActivity = time.Unix(0, last)
	}

	return Snapshot{
		StartedAt:        m.startedAt,
		Local:            local,
		Target:           cloneTCPAddr(m.cfg.TargetAddr),
		External:         external,
		STUNServer:       stunServer,
		TestMode:         m.cfg.TestMode,
		Connections:      active,
		MaxConnections:   m.cfg.MaxConnections,
		DroppedConns:     m.droppedConns.Load(),
		BytesFromClients: m.bytesFromClients.Load(),
		BytesToClients:   m.bytesToClients.Load(),
		KeepalivesSent:   m.keepalivesSent.Load(),
		MappingChecks:    m.mappingChecks.Load(),
		MappingChanges:   m.mappingChanges.Load(),
		LastActivity:     lastActivity,
	}
}

func (m *Mapper) acceptLoop(ctx context.Context, listener *net.TCPListener) {
	for {
		conn, err := listener.AcceptTCP()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			m.log.Printf("accept tcp client: %v", err)
			continue
		}

		if m.cfg.TestMode {
			go m.handleTestConn(conn)
			continue
		}
		go m.handleForwardConn(ctx, conn)
	}
}

func (m *Mapper) handleTestConn(conn *net.TCPConn) {
	defer closeTCPConn(m.log, "test client", conn)
	m.recordClientBytes(0)
	buf := make([]byte, 1024)
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		m.log.Printf("set tcp test read deadline: %v", err)
		return
	}
	n, err := conn.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			m.log.Printf("read tcp test request: %v", err)
			return
		}
	}
	if n > 0 {
		m.recordClientBytes(n)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		m.log.Printf("clear tcp test read deadline: %v", err)
		return
	}

	body := "It works! - natmap\r\n"
	response := fmt.Sprintf(
		"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: close\r\nServer: natmap\r\n\r\n%s",
		len(body),
		body,
	)
	if _, err := conn.Write([]byte(response)); err != nil {
		m.log.Printf("send tcp test response: %v", err)
		return
	}
	m.recordTargetBytes(len(response))
}

func (m *Mapper) handleForwardConn(ctx context.Context, inbound *net.TCPConn) {
	pair, err := m.registerConn(inbound)
	if err != nil {
		if errors.Is(err, errConnectionLimit) {
			m.droppedConns.Add(1)
		} else {
			m.log.Printf("register tcp client: %v", err)
		}
		closeTCPConn(m.log, "over-limit inbound", inbound)
		return
	}
	defer m.unregisterConn(pair)

	target, err := dialTCP(ctx, nil, m.cfg.TargetAddr, m.cfg.ProbeTimeout)
	if err != nil {
		m.noteTargetFailure(err)
		return
	}
	m.noteTargetRestored()
	m.setPairTarget(pair, target)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		copied, err := io.CopyBuffer(target, inbound, make([]byte, m.cfg.BufferSize))
		m.bytesFromClients.Add(uint64(copied))
		m.touch()
		if err != nil && !isBenignTCPError(err) {
			m.log.Printf("copy tcp client to target: %v", err)
		}
		closeWrite(m.log, "target", target)
		closeRead(m.log, "inbound", inbound)
	}()
	go func() {
		defer wg.Done()
		copied, err := io.CopyBuffer(inbound, target, make([]byte, m.cfg.BufferSize))
		m.bytesToClients.Add(uint64(copied))
		m.touch()
		if err != nil && !isBenignTCPError(err) {
			m.log.Printf("copy tcp target to client: %v", err)
		}
		closeWrite(m.log, "inbound", inbound)
		closeRead(m.log, "target", target)
	}()
	wg.Wait()
}

func (m *Mapper) registerConn(inbound *net.TCPConn) (*tcpPair, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.active) >= m.cfg.MaxConnections {
		return nil, errConnectionLimit
	}
	pair := &tcpPair{inbound: inbound}
	m.active[pair] = struct{}{}
	m.touch()
	return pair, nil
}

func (m *Mapper) unregisterConn(pair *tcpPair) {
	m.mu.Lock()
	delete(m.active, pair)
	target := pair.target
	m.mu.Unlock()
	if target != nil {
		closeTCPConn(m.log, "target", target)
	}
	closeTCPConn(m.log, "inbound", pair.inbound)
}

func (m *Mapper) closeConnections() {
	m.mu.Lock()
	pairs := make([]*tcpPair, 0, len(m.active))
	for pair := range m.active {
		pairs = append(pairs, pair)
	}
	targets := make(map[*tcpPair]*net.TCPConn, len(pairs))
	for _, pair := range pairs {
		targets[pair] = pair.target
	}
	m.mu.Unlock()

	for _, pair := range pairs {
		if target := targets[pair]; target != nil {
			closeTCPConn(m.log, "target", target)
		}
		closeTCPConn(m.log, "inbound", pair.inbound)
	}
}

func (m *Mapper) setPairTarget(pair *tcpPair, target *net.TCPConn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	pair.target = target
}

func (m *Mapper) sendKeepalive(ctx context.Context) error {
	if len(m.cfg.KeepaliveAddrs) == 0 {
		return nil
	}
	var lastErr error
	for range m.cfg.KeepaliveAddrs {
		if err := m.sendKeepaliveOnce(ctx); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	return lastErr
}

func (m *Mapper) sendKeepaliveOnce(ctx context.Context) error {
	conn, err := m.keepaliveConn(ctx)
	if err != nil {
		return err
	}

	if err := conn.SetDeadline(time.Now().Add(m.cfg.ProbeTimeout)); err != nil {
		return fmt.Errorf("set tcp keep-alive deadline: %w", err)
	}

	addr := m.currentKeepaliveAddr()
	if addr == nil {
		return nil
	}
	host := addr.IP.String()
	if host == "" || addr.IP.IsUnspecified() {
		host = "keepalive"
	}
	request := buildKeepaliveRequest(host)
	if _, err := conn.Write([]byte(request)); err != nil {
		m.dropKeepalive()
		return fmt.Errorf("send tcp keep-alive request: %w", err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear tcp keep-alive deadline: %w", err)
	}

	m.keepalivesSent.Add(1)
	return nil
}

func buildKeepaliveRequest(host string) string {
	return fmt.Sprintf(
		"HEAD /natmap-keep-alive HTTP/1.1\r\nHost: %s\r\nUser-Agent: natmap\r\nConnection: keep-alive\r\n\r\n",
		host,
	)
}

func (m *Mapper) keepaliveConn(ctx context.Context) (*net.TCPConn, error) {
	m.mu.Lock()
	conn := m.keepalive
	addr := m.currentKeepaliveAddrLocked()
	m.mu.Unlock()
	if conn != nil {
		return conn, nil
	}
	if addr == nil {
		return nil, errors.New("no tcp keep-alive address configured")
	}

	conn, err := dialTCP(ctx, m.cfg.BindAddr, addr, m.cfg.ProbeTimeout)
	if err != nil {
		m.advanceKeepaliveAddr()
		return nil, fmt.Errorf("dial tcp keep-alive %s from %s: %w", addr, m.cfg.BindAddr, err)
	}
	m.mu.Lock()
	if m.keepalive != nil {
		existing := m.keepalive
		m.mu.Unlock()
		closeTCPConn(m.log, "duplicate keep-alive", conn)
		return existing, nil
	}
	m.keepalive = conn
	m.mu.Unlock()
	return conn, nil
}

func (m *Mapper) dropKeepalive() {
	m.mu.Lock()
	conn := m.keepalive
	m.keepalive = nil
	m.mu.Unlock()
	closeTCPConn(m.log, "keep-alive", conn)
	m.advanceKeepaliveAddr()
}

func (m *Mapper) closeKeepalive() {
	m.mu.Lock()
	conn := m.keepalive
	m.keepalive = nil
	m.mu.Unlock()
	closeTCPConn(m.log, "keep-alive", conn)
}

func (m *Mapper) currentKeepaliveAddr() *net.TCPAddr {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneTCPAddr(m.currentKeepaliveAddrLocked())
}

func (m *Mapper) currentKeepaliveAddrLocked() *net.TCPAddr {
	if len(m.cfg.KeepaliveAddrs) == 0 {
		return nil
	}
	if m.keepIdx < 0 || m.keepIdx >= len(m.cfg.KeepaliveAddrs) {
		m.keepIdx = 0
	}
	return m.cfg.KeepaliveAddrs[m.keepIdx]
}

func (m *Mapper) advanceKeepaliveAddr() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.cfg.KeepaliveAddrs) == 0 {
		return
	}
	m.keepIdx = (m.keepIdx + 1) % len(m.cfg.KeepaliveAddrs)
}

func (m *Mapper) recordClientBytes(size int) {
	if size > 0 {
		m.bytesFromClients.Add(uint64(size))
	}
	m.touch()
}

func (m *Mapper) recordTargetBytes(size int) {
	if size > 0 {
		m.bytesToClients.Add(uint64(size))
	}
	m.touch()
}

func (m *Mapper) touch() {
	m.lastActivity.Store(time.Now().UnixNano())
}

func (m *Mapper) noteTargetFailure(err error) {
	if !m.targetDown.CompareAndSwap(false, true) {
		return
	}
	m.log.Printf("tcp target unavailable: tcp://%s: %v; suppressing repeats until restored", m.cfg.TargetAddr, err)
}

func (m *Mapper) noteTargetRestored() {
	if !m.targetDown.CompareAndSwap(true, false) {
		return
	}
	m.log.Printf("tcp target restored")
}

type noopLogger struct{}

func (noopLogger) Printf(string, ...any) {}

type failureState struct {
	failed bool
}

func (s *failureState) noteFailure(log Logger, label string, err error) {
	if s.failed {
		return
	}
	log.Printf("%s: %v", label, err)
	s.failed = true
}

func (s *failureState) noteRestored(log Logger, message string) {
	if !s.failed {
		return
	}
	if message != "" {
		log.Printf("%s", message)
	}
	s.failed = false
}

func dialTCP(ctx context.Context, local, remote *net.TCPAddr, timeout time.Duration) (*net.TCPConn, error) {
	dialCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	dialer := net.Dialer{
		LocalAddr: local,
		Control:   reuseControl,
	}
	conn, err := dialer.DialContext(dialCtx, "tcp4", remote.String())
	if err != nil {
		return nil, err
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("unexpected tcp connection type %T", conn)
	}
	return tcpConn, nil
}

func listenTCP(ctx context.Context, addr *net.TCPAddr) (*net.TCPListener, error) {
	cfg := net.ListenConfig{Control: reuseControl}
	listener, err := cfg.Listen(ctx, "tcp4", addr.String())
	if err != nil {
		return nil, err
	}
	tcpListener, ok := listener.(*net.TCPListener)
	if !ok {
		_ = listener.Close()
		return nil, fmt.Errorf("unexpected tcp listener type %T", listener)
	}
	return tcpListener, nil
}

func readSTUNMessage(conn *net.TCPConn) ([]byte, error) {
	header := make([]byte, 20)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err
	}
	msgLen := int(binary.BigEndian.Uint16(header[2:4]))
	if msgLen > 4096 {
		return nil, fmt.Errorf("unexpected tcp stun message length %d", msgLen)
	}
	packet := make([]byte, len(header)+msgLen)
	copy(packet, header)
	if msgLen == 0 {
		return packet, nil
	}
	if _, err := io.ReadFull(conn, packet[len(header):]); err != nil {
		return nil, err
	}
	return packet, nil
}

func reuseControl(_, _ string, raw syscall.RawConn) error {
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		sockErr = setReuseOptions(fd)
	}); err != nil {
		return err
	}
	return sockErr
}

func closeTCPConn(log Logger, name string, conn *net.TCPConn) {
	if conn == nil {
		return
	}
	if err := conn.Close(); err != nil && !isBenignTCPError(err) {
		log.Printf("close tcp %s: %v", name, err)
	}
}

func closeRead(log Logger, name string, conn *net.TCPConn) {
	if err := conn.CloseRead(); err != nil && !isBenignTCPError(err) {
		log.Printf("close tcp read side %s: %v", name, err)
	}
}

func closeWrite(log Logger, name string, conn *net.TCPConn) {
	if err := conn.CloseWrite(); err != nil && !isBenignTCPError(err) {
		log.Printf("close tcp write side %s: %v", name, err)
	}
}

func sameAddr(a, b *net.TCPAddr) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Port == b.Port && a.IP.Equal(b.IP)
}

func cloneTCPAddr(addr *net.TCPAddr) *net.TCPAddr {
	if addr == nil {
		return nil
	}
	return &net.TCPAddr{IP: cloneIP(addr.IP), Port: addr.Port, Zone: addr.Zone}
}

func cloneIP(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	out := make(net.IP, len(ip))
	copy(out, ip)
	return out
}
