// Package routermap tries to create temporary router port mappings with UPnP
// IGD, PCP, or NAT-PMP.
package routermap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

const (
	defaultLeaseDuration = time.Hour
	defaultTimeout       = 2 * time.Second
	renewEveryDivisor    = 2
	minRenewInterval     = 15 * time.Second
)

// Protocol is a transport protocol that can be mapped on the router.
type Protocol string

const (
	// ProtocolTCP maps a TCP port.
	ProtocolTCP Protocol = "TCP"
	// ProtocolUDP maps a UDP port.
	ProtocolUDP Protocol = "UDP"
)

// Logger is the minimal logging contract used by this package.
type Logger interface {
	Printf(format string, args ...any)
}

// Config controls automatic router port mapping.
type Config struct {
	LocalIP       net.IP
	Port          int
	Protocols     []Protocol
	LeaseDuration time.Duration
	Timeout       time.Duration
	Description   string
	Logger        Logger
}

// Mapping describes one router-created port mapping.
type Mapping struct {
	Method        string
	Protocol      Protocol
	InternalIP    net.IP
	InternalPort  int
	ExternalIP    net.IP
	ExternalPort  int
	LeaseDuration time.Duration
}

type lease interface {
	Mapping() Mapping
	Renew(context.Context) error
	Delete(context.Context) error
}

type noopLogger struct{}

func (noopLogger) Printf(string, ...any) {}

// Run tries to create router mappings and keeps them renewed until ctx ends.
// Initial discovery and mapping failures are intentionally quiet; this is an
// opportunistic supplement to STUN punching, not a hard startup dependency.
func Run(ctx context.Context, cfg Config) error {
	cfg = normalizeConfig(cfg)
	if err := validateConfig(cfg); err != nil {
		return err
	}

	leases := discoverAndMap(ctx, cfg)
	if len(leases) == 0 {
		return nil
	}
	for _, item := range leases {
		logMapping(cfg.Logger, item.Mapping())
	}
	maintainLeases(ctx, cfg.Logger, leases, cfg.Timeout, cfg.LeaseDuration)
	return nil
}

func normalizeConfig(cfg Config) Config {
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = defaultLeaseDuration
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.Description == "" {
		cfg.Description = "natmap"
	}
	if len(cfg.Protocols) == 0 {
		cfg.Protocols = []Protocol{ProtocolUDP, ProtocolTCP}
	}
	if cfg.Logger == nil {
		cfg.Logger = noopLogger{}
	}
	return cfg
}

func validateConfig(cfg Config) error {
	if cfg.Port <= 0 || cfg.Port > 65535 {
		return fmt.Errorf("invalid router mapping port %d", cfg.Port)
	}
	if cfg.LocalIP == nil || cfg.LocalIP.To4() == nil {
		return errors.New("router mapping requires an IPv4 local IP")
	}
	for _, proto := range cfg.Protocols {
		if proto != ProtocolTCP && proto != ProtocolUDP {
			return fmt.Errorf("unsupported router mapping protocol %q", proto)
		}
	}
	return nil
}

func discoverAndMap(ctx context.Context, cfg Config) []lease {
	protocols := uniqueProtocols(cfg.Protocols)
	leases := make([]lease, 0, len(protocols))
	mapped := make(map[Protocol]struct{})

	upnpCtx, upnpCancel := context.WithTimeout(ctx, cfg.Timeout)
	upnpLeases, routerHosts := tryUPnP(upnpCtx, cfg, protocols)
	upnpCancel()
	for _, item := range upnpLeases {
		leases = append(leases, item)
		mapped[item.Mapping().Protocol] = struct{}{}
	}

	missing := missingProtocols(protocols, mapped)
	if len(missing) == 0 {
		return leases
	}
	candidates := gatewayCandidates(cfg.LocalIP, routerHosts)
	pcpLeases := tryPCP(ctx, cfg, missing, candidates)
	for _, item := range pcpLeases {
		leases = append(leases, item)
		mapped[item.Mapping().Protocol] = struct{}{}
	}

	missing = missingProtocols(protocols, mapped)
	if len(missing) == 0 {
		return leases
	}
	pmpLeases := tryNATPMP(ctx, cfg, missing, candidates)
	return append(leases, pmpLeases...)
}

func uniqueProtocols(in []Protocol) []Protocol {
	out := make([]Protocol, 0, len(in))
	seen := make(map[Protocol]struct{}, len(in))
	for _, proto := range in {
		if _, ok := seen[proto]; ok {
			continue
		}
		seen[proto] = struct{}{}
		out = append(out, proto)
	}
	return out
}

func missingProtocols(protocols []Protocol, mapped map[Protocol]struct{}) []Protocol {
	out := make([]Protocol, 0, len(protocols))
	for _, proto := range protocols {
		if _, ok := mapped[proto]; !ok {
			out = append(out, proto)
		}
	}
	return out
}

func maintainLeases(ctx context.Context, log Logger, leases []lease, timeout time.Duration, requested time.Duration) {
	interval := renewInterval(leases, requested)
	timer := time.NewTimer(interval)
	defer timer.Stop()
	var renewState failureState

	for {
		select {
		case <-ctx.Done():
			deleteLeases(log, leases, timeout)
			return
		case <-timer.C:
			if err := renewLeases(ctx, leases, timeout); err != nil {
				renewState.noteFailure(log, "router mapping renewal failed", err)
			} else {
				renewState.noteRestored(log, "router mapping renewed")
			}
			// Routers may grant a shorter lifetime than requested, so derive
			// the next renewal from the latest granted durations.
			interval = renewInterval(leases, requested)
			timer.Reset(interval)
		}
	}
}

// renewInterval returns how long to wait before renewing leases. Per RFC 6886
// and RFC 6887 a client renews relative to the lifetime the router actually
// granted, not the one it requested: this uses half of the shortest granted
// lifetime, falls back to the requested duration when a router reports none,
// and never waits less than minRenewInterval.
func renewInterval(leases []lease, requested time.Duration) time.Duration {
	base := requested
	for _, item := range leases {
		granted := item.Mapping().LeaseDuration
		if granted > 0 && granted < base {
			base = granted
		}
	}
	if base <= 0 {
		base = defaultLeaseDuration
	}
	interval := base / renewEveryDivisor
	if interval < minRenewInterval {
		interval = minRenewInterval
	}
	return interval
}

// renewLeases renews every lease, giving each its own timeout so a slow or
// failing lease cannot starve the others, and reports a joined error if any
// renewal failed (nil when all succeed).
func renewLeases(ctx context.Context, leases []lease, timeout time.Duration) error {
	var errs []error
	for _, item := range leases {
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		err := item.Renew(attemptCtx)
		cancel()
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func deleteLeases(log Logger, leases []lease, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, item := range leases {
		if err := item.Delete(ctx); err != nil {
			log.Printf("router mapping cleanup failed: %v", err)
		}
	}
}

func perAttemptContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return context.WithTimeout(parent, timeout)
}

func logMapping(log Logger, mapping Mapping) {
	externalHost := "external"
	if mapping.ExternalIP != nil && !mapping.ExternalIP.IsUnspecified() {
		externalHost = mapping.ExternalIP.String()
	}
	proto := string(mapping.Protocol)
	lowerProto := lowerProtocol(mapping.Protocol)
	log.Printf(
		"router mapped: %s://%s:%d -> %s://%s:%d (%s)",
		lowerProto,
		externalHost,
		mapping.ExternalPort,
		lowerProto,
		mapping.InternalIP,
		mapping.InternalPort,
		proto+"/"+mapping.Method,
	)
}

func lowerProtocol(proto Protocol) string {
	switch proto {
	case ProtocolTCP:
		return "tcp"
	case ProtocolUDP:
		return "udp"
	default:
		return "port"
	}
}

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
	log.Printf("%s", message)
	s.failed = false
}
