package routermap

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"time"
)

const (
	natPMPVersion       byte   = 0
	natPMPExternalAddr  byte   = 0
	natPMPMapUDP        byte   = 1
	natPMPMapTCP        byte   = 2
	natPMPResponseMask  byte   = 0x80
	natPMPSuccess       uint16 = 0
	natPMPMappingLength        = 16
)

type natPMPLease struct {
	gateway *net.UDPAddr
	cfg     Config
	proto   Protocol
	mapping Mapping
}

func tryNATPMP(ctx context.Context, cfg Config, protocols []Protocol, gateways []*net.UDPAddr) []lease {
	leases := make([]lease, 0, len(protocols))
	mapped := make(map[Protocol]struct{}, len(protocols))
	for _, gateway := range gateways {
		attemptCtx, cancel := perAttemptContext(ctx, cfg.Timeout)
		externalIP, err := natPMPExternalIP(attemptCtx, gateway)
		cancel()
		if err != nil {
			continue
		}
		for _, proto := range protocols {
			if _, ok := mapped[proto]; ok {
				continue
			}
			item := &natPMPLease{gateway: gateway, cfg: cfg, proto: proto}
			attemptCtx, cancel := perAttemptContext(ctx, cfg.Timeout)
			err := item.renewWithExternalIP(attemptCtx, externalIP)
			cancel()
			if err != nil {
				continue
			}
			leases = append(leases, item)
			mapped[proto] = struct{}{}
		}
	}
	return leases
}

func (l *natPMPLease) Mapping() Mapping {
	return l.mapping
}

func (l *natPMPLease) Renew(ctx context.Context) error {
	externalIP, err := natPMPExternalIP(ctx, l.gateway)
	if err != nil {
		return err
	}
	return l.renewWithExternalIP(ctx, externalIP)
}

func (l *natPMPLease) renewWithExternalIP(ctx context.Context, externalIP net.IP) error {
	response, err := natPMPRequest(ctx, l.gateway, buildNATPMPMapRequest(l.cfg, l.proto, l.cfg.LeaseDuration))
	if err != nil {
		return err
	}
	mapping, err := parseNATPMPMapResponse(response, l.cfg, l.proto, externalIP)
	if err != nil {
		return err
	}
	l.mapping = mapping
	return nil
}

func (l *natPMPLease) Delete(ctx context.Context) error {
	_, err := natPMPRequest(ctx, l.gateway, buildNATPMPMapRequest(l.cfg, l.proto, 0))
	return err
}

func natPMPExternalIP(ctx context.Context, gateway *net.UDPAddr) (net.IP, error) {
	response, err := natPMPRequest(ctx, gateway, []byte{natPMPVersion, natPMPExternalAddr})
	if err != nil {
		return nil, err
	}
	if len(response) < 12 {
		return nil, fmt.Errorf("short NAT-PMP external address response: %d bytes", len(response))
	}
	if response[0] != natPMPVersion || response[1] != natPMPResponseMask|natPMPExternalAddr {
		return nil, fmt.Errorf("unexpected NAT-PMP external address response")
	}
	if result := binary.BigEndian.Uint16(response[2:4]); result != natPMPSuccess {
		return nil, fmt.Errorf("NAT-PMP external address result code %d", result)
	}
	return cloneIP(net.IPv4(response[8], response[9], response[10], response[11])), nil
}

func buildNATPMPMapRequest(cfg Config, proto Protocol, lease time.Duration) []byte {
	packet := make([]byte, 12)
	packet[0] = natPMPVersion
	packet[1] = natPMPOpcode(proto)
	binary.BigEndian.PutUint16(packet[4:6], uint16(cfg.Port))
	binary.BigEndian.PutUint16(packet[6:8], uint16(cfg.Port))
	binary.BigEndian.PutUint32(packet[8:12], uint32(lease.Seconds()))
	return packet
}

func parseNATPMPMapResponse(packet []byte, cfg Config, proto Protocol, externalIP net.IP) (Mapping, error) {
	if len(packet) < natPMPMappingLength {
		return Mapping{}, fmt.Errorf("short NAT-PMP mapping response: %d bytes", len(packet))
	}
	if packet[0] != natPMPVersion || packet[1] != natPMPResponseMask|natPMPOpcode(proto) {
		return Mapping{}, fmt.Errorf("unexpected NAT-PMP mapping response")
	}
	if result := binary.BigEndian.Uint16(packet[2:4]); result != natPMPSuccess {
		return Mapping{}, fmt.Errorf("NAT-PMP mapping result code %d", result)
	}
	internalPort := int(binary.BigEndian.Uint16(packet[8:10]))
	externalPort := int(binary.BigEndian.Uint16(packet[10:12]))
	if internalPort != cfg.Port || externalPort == 0 {
		return Mapping{}, fmt.Errorf("NAT-PMP mapped unexpected ports %d/%d", internalPort, externalPort)
	}
	return Mapping{
		Method:        "NAT-PMP",
		Protocol:      proto,
		InternalIP:    cloneIP(cfg.LocalIP),
		InternalPort:  cfg.Port,
		ExternalIP:    cloneIP(externalIP),
		ExternalPort:  externalPort,
		LeaseDuration: time.Duration(binary.BigEndian.Uint32(packet[12:16])) * time.Second,
	}, nil
}

func natPMPRequest(ctx context.Context, gateway *net.UDPAddr, packet []byte) ([]byte, error) {
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(defaultTimeout)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if _, err := conn.WriteToUDP(packet, gateway); err != nil {
		return nil, err
	}
	buf := make([]byte, 1500)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	out := make([]byte, n)
	copy(out, buf[:n])
	return out, nil
}

func natPMPOpcode(proto Protocol) byte {
	if proto == ProtocolTCP {
		return natPMPMapTCP
	}
	return natPMPMapUDP
}
