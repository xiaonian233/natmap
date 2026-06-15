// Package udpmap keeps a UDP NAT mapping alive and proxies traffic to a local
// UDP service through the same source port used for STUN discovery.
package udpmap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"natmap/internal/stun"
)

const (
	defaultBufferSize  = 64 * 1024
	defaultMaxSessions = 1024
	readBufferSize     = 4 * 1024 * 1024
	writeBufferSize    = 4 * 1024 * 1024
)

var errSessionLimit = errors.New("udp session limit reached")

// Logger is the minimal logging contract used by Mapper.
type Logger interface {
	Printf(format string, args ...any)
}

// Mapping describes the current local-to-public UDP NAT mapping.
type Mapping struct {
	Local    *net.UDPAddr
	External *net.UDPAddr
}

// Snapshot is a point-in-time copy of mapper status for CLI reporting.
type Snapshot struct {
	StartedAt          time.Time
	Local              *net.UDPAddr
	Target             *net.UDPAddr
	External           *net.UDPAddr
	STUNServer         *net.UDPAddr
	Diagnosis          Diagnosis
	TestMode           bool
	Sessions           int
	MaxSessions        int
	PacketsFromClients uint64
	BytesFromClients   uint64
	PacketsToClients   uint64
	BytesToClients     uint64
	DroppedPackets     uint64
	KeepalivesSent     uint64
	MappingChecks      uint64
	MappingChanges     uint64
	LastActivity       time.Time
}

// Diagnosis summarizes how stable the observed NAT mapping looks across STUN
// servers.
type Diagnosis struct {
	CheckedAt      time.Time
	Enabled        bool
	Reachable      int
	Failed         int
	UniqueMappings int
	Stable         bool
	Confidence     string
	Summary        string
	Mappings       []MappingObservation
	Failures       []ProbeFailure
}

// MappingObservation is one successful STUN observation.
type MappingObservation struct {
	Server   *net.UDPAddr
	External *net.UDPAddr
}

// ProbeFailure records a failed STUN probe.
type ProbeFailure struct {
	Server *net.UDPAddr
	Error  string
}

// Config controls a UDP NAT mapping and proxy instance.
type Config struct {
	BindAddr        *net.UDPAddr
	TargetAddr      *net.UDPAddr
	TestMode        bool
	STUNServers     []*net.UDPAddr
	KeepaliveAddr   *net.UDPAddr
	KeepaliveAddrs  []*net.UDPAddr
	Interval        time.Duration
	RecheckInterval time.Duration
	SessionTTL      time.Duration
	ProbeTimeout    time.Duration
	Diagnose        bool
	MaxSessions     int
	BufferSize      int
	Logger          Logger
	OnMapping       func(context.Context, Mapping) error
	StatusInterval  time.Duration
	OnStatus        func(context.Context, Snapshot)
}

// Mapper owns the public UDP socket used for STUN, keep-alive, and forwarding.
type Mapper struct {
	cfg Config
	log Logger

	startedAt time.Time
	conn      *net.UDPConn

	mu       sync.Mutex
	sessions map[string]*session
	waiters  map[[12]byte]chan probePacket
	mapping  *net.UDPAddr
	stun     stunState
	diag     Diagnosis
	keepIdx  int

	packetsFromClients atomic.Uint64
	bytesFromClients   atomic.Uint64
	packetsToClients   atomic.Uint64
	bytesToClients     atomic.Uint64
	droppedPackets     atomic.Uint64
	keepalivesSent     atomic.Uint64
	mappingChecks      atomic.Uint64
	mappingChanges     atomic.Uint64
	lastActivity       atomic.Int64
	targetDown         atomic.Bool
}

type probePacket struct {
	data []byte
	from *net.UDPAddr
}

type stunState struct {
	index  int
	server *net.UDPAddr
}

type stunCandidate struct {
	index int
	addr  *net.UDPAddr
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
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 2 * time.Minute
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 3 * time.Second
	}
	if cfg.MaxSessions < 0 {
		return nil, errors.New("max sessions cannot be negative")
	}
	if cfg.MaxSessions == 0 {
		cfg.MaxSessions = defaultMaxSessions
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultBufferSize
	}
	if cfg.Logger == nil {
		cfg.Logger = noopLogger{}
	}
	if len(cfg.KeepaliveAddrs) == 0 && cfg.KeepaliveAddr != nil {
		cfg.KeepaliveAddrs = []*net.UDPAddr{cfg.KeepaliveAddr}
	}

	return &Mapper{
		startedAt: time.Now(),
		cfg:       cfg,
		log:       cfg.Logger,
		sessions:  make(map[string]*session),
		waiters:   make(map[[12]byte]chan probePacket),
	}, nil
}

// Run starts the mapper and blocks until ctx is canceled or a fatal startup
// error occurs.
func (m *Mapper) Run(ctx context.Context) error {
	conn, err := net.ListenUDP("udp4", m.cfg.BindAddr)
	if err != nil {
		return fmt.Errorf("listen udp %s: %w", m.cfg.BindAddr, err)
	}
	m.mu.Lock()
	m.conn = conn
	m.mu.Unlock()
	defer func() {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close public socket: %v", closeErr)
		}
		m.closeSessions()
		m.mu.Lock()
		if m.conn == conn {
			m.conn = nil
		}
		m.mu.Unlock()
	}()

	if err := conn.SetReadBuffer(readBufferSize); err != nil {
		m.log.Printf("set udp read buffer: %v", err)
	}
	if err := conn.SetWriteBuffer(writeBufferSize); err != nil {
		m.log.Printf("set udp write buffer: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.readLoop(runCtx)
	}()
	defer wg.Wait()

	go func() {
		<-runCtx.Done()
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close public socket after context cancellation: %v", closeErr)
		}
	}()

	if err := m.refreshMappingWithLog(runCtx, "initial", false); err != nil {
		cancel()
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			m.log.Printf("close public socket after startup failure: %v", closeErr)
		}
		return err
	}
	keepaliveState := failureState{}
	if err := m.sendKeepalive(); err != nil {
		keepaliveState.noteFailure(m.log, "keep-alive send failed", err)
	}
	recheckState := failureState{}
	if err := m.refreshMappingWithLog(runCtx, "post-keepalive", false); err != nil {
		recheckState.noteFailure(m.log, "post-keepalive mapping check failed", err)
	}
	m.logRoute()
	if m.cfg.Diagnose {
		m.runDiagnosis(runCtx)
	}

	if m.cfg.OnStatus != nil && m.cfg.StatusInterval > 0 {
		m.cfg.OnStatus(runCtx, m.Snapshot())
	}
	m.controlLoop(runCtx, keepaliveState, recheckState)
	return nil
}

func (m *Mapper) controlLoop(ctx context.Context, keepaliveState failureState, recheckState failureState) {
	keepTicker := time.NewTicker(m.cfg.Interval)
	defer keepTicker.Stop()

	recheckTicker := time.NewTicker(m.cfg.RecheckInterval)
	defer recheckTicker.Stop()

	cleanupTicker := time.NewTicker(m.cfg.SessionTTL / 2)
	defer cleanupTicker.Stop()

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
			err := m.sendKeepalive()
			if err != nil {
				keepaliveState.noteFailure(m.log, "keep-alive send failed", err)
			} else {
				keepaliveState.noteRestored(m.log, "keep-alive restored")
			}
		case <-recheckTicker.C:
			err := m.refreshMapping(ctx, "recheck")
			if err != nil {
				recheckState.noteFailure(m.log, "mapping recheck failed", err)
			} else {
				recheckState.noteRestored(m.log, "mapping recheck restored")
			}
		case now := <-cleanupTicker.C:
			m.cleanupSessions(now)
		case <-statusC:
			m.cfg.OnStatus(ctx, m.Snapshot())
		}
	}
}

func (m *Mapper) refreshMapping(ctx context.Context, reason string) error {
	return m.refreshMappingWithLog(ctx, reason, true)
}

func (m *Mapper) refreshMappingWithLog(ctx context.Context, reason string, logChange bool) error {
	m.mappingChecks.Add(1)
	external, err := m.probeMapping(ctx)
	if err != nil {
		return fmt.Errorf("probe mapping: %w", err)
	}

	changed := m.setMapping(external)
	if changed {
		m.mappingChanges.Add(1)
		local := cloneUDPAddr(m.conn.LocalAddr().(*net.UDPAddr))
		if logChange {
			m.logMappingChange(external, local)
		}
		if m.cfg.OnMapping != nil {
			if err := m.cfg.OnMapping(ctx, Mapping{Local: local, External: cloneUDPAddr(external)}); err != nil {
				m.log.Printf("mapping notification failed: %v", err)
			}
		}
	}
	return nil
}

func (m *Mapper) probeMapping(ctx context.Context) (*net.UDPAddr, error) {
	var lastErr error
	failures := 0
	for _, server := range m.orderedSTUNServers() {
		addr, err := m.probeServer(ctx, server.addr)
		if err == nil {
			m.setSTUNServer(server)
			return addr, nil
		}
		lastErr = err
		failures++
	}
	return nil, fmt.Errorf("all %d STUN servers failed; last error: %w", failures, lastErr)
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
		server: cloneUDPAddr(server.addr),
	}
}

func (m *Mapper) probeServer(ctx context.Context, server *net.UDPAddr) (*net.UDPAddr, error) {
	txID, err := stun.NewTransactionID()
	if err != nil {
		return nil, err
	}

	ch := make(chan probePacket, 1)
	m.registerWaiter(txID, ch)
	defer m.unregisterWaiter(txID)

	if _, err := m.conn.WriteToUDP(stun.BuildBindingRequest(txID), server); err != nil {
		return nil, fmt.Errorf("send stun binding request to %s: %w", server, err)
	}

	timer := time.NewTimer(m.cfg.ProbeTimeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("timeout after %s", m.cfg.ProbeTimeout)
	case pkt := <-ch:
		addr, err := stun.ParseMappedAddress(pkt.data, txID)
		if err != nil {
			return nil, fmt.Errorf("parse response from %s: %w", pkt.from, err)
		}
		return addr, nil
	}
}

func (m *Mapper) runDiagnosis(ctx context.Context) {
	diag := m.diagnoseMapping(ctx)
	m.setDiagnosis(diag)
	m.log.Printf("diagnosis: %s", diag.Summary)
}

func (m *Mapper) diagnoseMapping(ctx context.Context) Diagnosis {
	diag := Diagnosis{
		CheckedAt: time.Now(),
		Enabled:   true,
	}
	seen := make(map[string]struct{})
	for _, server := range m.orderedSTUNServers() {
		external, err := m.probeServer(ctx, server.addr)
		if err != nil {
			diag.Failed++
			diag.Failures = append(diag.Failures, ProbeFailure{
				Server: cloneUDPAddr(server.addr),
				Error:  err.Error(),
			})
			continue
		}
		m.setSTUNServer(server)
		diag.Reachable++
		diag.Mappings = append(diag.Mappings, MappingObservation{
			Server:   cloneUDPAddr(server.addr),
			External: cloneUDPAddr(external),
		})
		seen[external.String()] = struct{}{}
	}

	diag.UniqueMappings = len(seen)
	diag.Stable = diag.Reachable > 1 && diag.UniqueMappings == 1
	diag.Confidence, diag.Summary = diagnosisVerdict(diag)
	return diag
}

func diagnosisVerdict(diag Diagnosis) (string, string) {
	switch {
	case diag.Reachable == 0:
		return "none", "no STUN server answered; cannot judge NAT mapping"
	case diag.Reachable == 1:
		return "low", "only one STUN server answered; mapping exists but NAT stability is uncertain"
	case diag.UniqueMappings == 1:
		return "high", fmt.Sprintf(
			"stable public mapping across %d STUN servers; direct UDP hosting is likely if firewall allows it",
			diag.Reachable,
		)
	default:
		return "low", fmt.Sprintf(
			"public mapping changed across STUN servers (%d variants); NAT may be symmetric or port-dependent, relay/UPnP may be required",
			diag.UniqueMappings,
		)
	}
}

func (m *Mapper) setDiagnosis(diag Diagnosis) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.diag = cloneDiagnosis(diag)
}

func (m *Mapper) registerWaiter(txID [12]byte, ch chan probePacket) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waiters[txID] = ch
}

func (m *Mapper) unregisterWaiter(txID [12]byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.waiters, txID)
}

func (m *Mapper) setMapping(addr *net.UDPAddr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sameAddr(m.mapping, addr) {
		return false
	}
	m.mapping = cloneUDPAddr(addr)
	return true
}

func (m *Mapper) logRoute() {
	local := cloneUDPAddr(m.conn.LocalAddr().(*net.UDPAddr))
	m.mu.Lock()
	external := cloneUDPAddr(m.mapping)
	m.mu.Unlock()

	if m.cfg.TestMode {
		m.log.Printf("udp ready: udp://%s (test)", external)
		return
	}
	m.log.Printf("udp ready: udp://%s -> udp://%s (local udp://%s)", external, m.cfg.TargetAddr, local)
}

func (m *Mapper) logMappingChange(external, local *net.UDPAddr) {
	if m.cfg.TestMode {
		m.log.Printf("udp changed: udp://%s (test)", external)
		return
	}
	m.log.Printf("udp changed: udp://%s -> udp://%s (local udp://%s)", external, m.cfg.TargetAddr, local)
}

// Snapshot returns a concurrency-safe copy of the current mapper status.
func (m *Mapper) Snapshot() Snapshot {
	m.mu.Lock()
	conn := m.conn
	sessions := len(m.sessions)
	external := cloneUDPAddr(m.mapping)
	stunServer := cloneUDPAddr(m.stun.server)
	diag := cloneDiagnosis(m.diag)
	m.mu.Unlock()

	var local *net.UDPAddr
	if conn != nil {
		if addr, ok := conn.LocalAddr().(*net.UDPAddr); ok {
			local = cloneUDPAddr(addr)
		}
	}

	var lastActivity time.Time
	if last := m.lastActivity.Load(); last > 0 {
		lastActivity = time.Unix(0, last)
	}

	return Snapshot{
		StartedAt:          m.startedAt,
		Local:              local,
		Target:             cloneUDPAddr(m.cfg.TargetAddr),
		External:           external,
		STUNServer:         stunServer,
		Diagnosis:          diag,
		TestMode:           m.cfg.TestMode,
		Sessions:           sessions,
		MaxSessions:        m.cfg.MaxSessions,
		PacketsFromClients: m.packetsFromClients.Load(),
		BytesFromClients:   m.bytesFromClients.Load(),
		PacketsToClients:   m.packetsToClients.Load(),
		BytesToClients:     m.bytesToClients.Load(),
		DroppedPackets:     m.droppedPackets.Load(),
		KeepalivesSent:     m.keepalivesSent.Load(),
		MappingChecks:      m.mappingChecks.Load(),
		MappingChanges:     m.mappingChanges.Load(),
		LastActivity:       lastActivity,
	}
}

func (m *Mapper) readLoop(ctx context.Context) {
	buf := make([]byte, m.cfg.BufferSize)
	for {
		n, remote, err := m.conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			m.log.Printf("read public udp socket: %v", err)
			continue
		}
		if n == 0 {
			continue
		}

		packet := buf[:n]
		if m.dispatchSTUN(packet, remote) {
			continue
		}
		if m.isKeepaliveAddr(remote) {
			continue
		}
		if m.cfg.TargetAddr != nil && sameAddr(remote, m.cfg.TargetAddr) {
			continue
		}
		m.handleInbound(ctx, remote, packet)
	}
}

func (m *Mapper) dispatchSTUN(packet []byte, remote *net.UDPAddr) bool {
	txID, ok := stun.TransactionID(packet)
	if !ok {
		return false
	}

	m.mu.Lock()
	ch := m.waiters[txID]
	m.mu.Unlock()
	if ch == nil {
		return true
	}

	copied := make([]byte, len(packet))
	copy(copied, packet)
	select {
	case ch <- probePacket{data: copied, from: cloneUDPAddr(remote)}:
	default:
	}
	return true
}

func (m *Mapper) handleInbound(ctx context.Context, remote *net.UDPAddr, packet []byte) {
	m.recordClientPacket(len(packet))
	if m.cfg.TestMode {
		reply := []byte("It works! - natmap\r\n")
		if _, err := m.conn.WriteToUDP(reply, remote); err != nil {
			m.log.Printf("send test response to %s: %v", remote, err)
		}
		m.recordTargetPacket(len(reply))
		return
	}

	s, err := m.getOrCreateSession(ctx, remote)
	if err != nil {
		if errors.Is(err, errSessionLimit) {
			return
		}
		m.noteTargetFailure(err)
		return
	}
	s.touch(time.Now())
	if _, err := s.conn.Write(packet); err != nil {
		m.noteTargetFailure(err)
		m.dropSession(remote.String(), s)
	}
}

func (m *Mapper) getOrCreateSession(ctx context.Context, remote *net.UDPAddr) (*session, error) {
	key := remote.String()

	m.mu.Lock()
	if s := m.sessions[key]; s != nil {
		m.mu.Unlock()
		return s, nil
	}
	if len(m.sessions) >= m.cfg.MaxSessions {
		m.mu.Unlock()
		m.droppedPackets.Add(1)
		return nil, errSessionLimit
	}
	m.mu.Unlock()

	targetConn, err := net.DialUDP("udp4", nil, m.cfg.TargetAddr)
	if err != nil {
		return nil, fmt.Errorf("dial target %s: %w", m.cfg.TargetAddr, err)
	}
	s := newSession(remote, targetConn)

	m.mu.Lock()
	if existing := m.sessions[key]; existing != nil {
		m.mu.Unlock()
		if closeErr := s.close(); closeErr != nil {
			m.log.Printf("close duplicate session for %s: %v", remote, closeErr)
		}
		return existing, nil
	}
	if len(m.sessions) >= m.cfg.MaxSessions {
		m.mu.Unlock()
		if closeErr := s.close(); closeErr != nil {
			m.log.Printf("close over-limit session for %s: %v", remote, closeErr)
		}
		m.droppedPackets.Add(1)
		return nil, errSessionLimit
	}
	m.sessions[key] = s
	m.mu.Unlock()

	go s.run(ctx, m.conn, m, m.cfg.BufferSize, func() {
		m.dropSession(key, s)
	})
	return s, nil
}

func (m *Mapper) dropSession(key string, s *session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions[key] != s {
		return
	}
	delete(m.sessions, key)
	if err := s.close(); err != nil && !errors.Is(err, net.ErrClosed) {
		m.log.Printf("close session %s: %v", key, err)
	}
}

func (m *Mapper) cleanupSessions(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, s := range m.sessions {
		if s.idleFor(now) <= m.cfg.SessionTTL {
			continue
		}
		delete(m.sessions, key)
		if err := s.close(); err != nil && !errors.Is(err, net.ErrClosed) {
			m.log.Printf("close idle session %s: %v", key, err)
		}
	}
}

func (m *Mapper) closeSessions() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, s := range m.sessions {
		delete(m.sessions, key)
		if err := s.close(); err != nil && !errors.Is(err, net.ErrClosed) {
			m.log.Printf("close session %s: %v", key, err)
		}
	}
}

func (m *Mapper) sendKeepalive() error {
	addr := m.currentKeepaliveAddr()
	if addr == nil {
		return nil
	}
	packet, err := buildDNSQuery()
	if err != nil {
		return err
	}
	if _, err := m.conn.WriteToUDP(packet, addr); err != nil {
		m.advanceKeepaliveAddr()
		return fmt.Errorf("send keep-alive to %s: %w", addr, err)
	}
	m.keepalivesSent.Add(1)
	return nil
}

func (m *Mapper) isKeepaliveAddr(addr *net.UDPAddr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, item := range m.cfg.KeepaliveAddrs {
		if sameAddr(addr, item) {
			return true
		}
	}
	return false
}

func (m *Mapper) currentKeepaliveAddr() *net.UDPAddr {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.cfg.KeepaliveAddrs) == 0 {
		return nil
	}
	if m.keepIdx < 0 || m.keepIdx >= len(m.cfg.KeepaliveAddrs) {
		m.keepIdx = 0
	}
	return cloneUDPAddr(m.cfg.KeepaliveAddrs[m.keepIdx])
}

func (m *Mapper) advanceKeepaliveAddr() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.cfg.KeepaliveAddrs) == 0 {
		return
	}
	m.keepIdx = (m.keepIdx + 1) % len(m.cfg.KeepaliveAddrs)
}

func (m *Mapper) recordClientPacket(size int) {
	m.packetsFromClients.Add(1)
	m.bytesFromClients.Add(uint64(size))
	m.lastActivity.Store(time.Now().UnixNano())
}

func (m *Mapper) recordTargetPacket(size int) {
	m.packetsToClients.Add(1)
	m.bytesToClients.Add(uint64(size))
	m.lastActivity.Store(time.Now().UnixNano())
}

func (m *Mapper) noteTargetFailure(err error) {
	if !m.targetDown.CompareAndSwap(false, true) {
		return
	}
	m.log.Printf("udp target unavailable: udp://%s: %v; suppressing repeats until restored", m.cfg.TargetAddr, err)
}

func (m *Mapper) noteTargetRestored() {
	if !m.targetDown.CompareAndSwap(true, false) {
		return
	}
	m.log.Printf("udp target restored")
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

type session struct {
	remote    *net.UDPAddr
	conn      *net.UDPConn
	lastSeen  atomic.Int64
	closeOnce sync.Once
	closeErr  error
}

func newSession(remote *net.UDPAddr, conn *net.UDPConn) *session {
	s := &session{
		remote: cloneUDPAddr(remote),
		conn:   conn,
	}
	s.touch(time.Now())
	return s
}

func (s *session) touch(now time.Time) {
	s.lastSeen.Store(now.UnixNano())
}

func (s *session) idleFor(now time.Time) time.Duration {
	last := s.lastSeen.Load()
	if last == 0 {
		return 0
	}
	return now.Sub(time.Unix(0, last))
}

func (s *session) run(
	ctx context.Context,
	publicConn *net.UDPConn,
	mapper *Mapper,
	bufferSize int,
	onExit func(),
) {
	defer onExit()
	buf := make([]byte, bufferSize)
	for {
		if err := s.conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			mapper.log.Printf("set target read deadline for %s: %v", s.remote, err)
			return
		}
		n, err := s.conn.Read(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			mapper.log.Printf("read target response for %s: %v", s.remote, err)
			return
		}
		if n == 0 {
			continue
		}
		if _, err := publicConn.WriteToUDP(buf[:n], s.remote); err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			mapper.log.Printf("send target response to %s: %v", s.remote, err)
			return
		}
		mapper.noteTargetRestored()
		mapper.recordTargetPacket(n)
	}
}

func (s *session) close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.conn.Close()
	})
	return s.closeErr
}

func sameAddr(a, b *net.UDPAddr) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Port == b.Port && a.IP.Equal(b.IP)
}

func cloneUDPAddr(addr *net.UDPAddr) *net.UDPAddr {
	if addr == nil {
		return nil
	}
	ip := make(net.IP, len(addr.IP))
	copy(ip, addr.IP)
	return &net.UDPAddr{IP: ip, Port: addr.Port, Zone: addr.Zone}
}

func cloneDiagnosis(diag Diagnosis) Diagnosis {
	out := diag
	if diag.Mappings != nil {
		out.Mappings = make([]MappingObservation, len(diag.Mappings))
		for i, item := range diag.Mappings {
			out.Mappings[i] = MappingObservation{
				Server:   cloneUDPAddr(item.Server),
				External: cloneUDPAddr(item.External),
			}
		}
	}
	if diag.Failures != nil {
		out.Failures = make([]ProbeFailure, len(diag.Failures))
		for i, item := range diag.Failures {
			out.Failures[i] = ProbeFailure{
				Server: cloneUDPAddr(item.Server),
				Error:  item.Error,
			}
		}
	}
	return out
}
