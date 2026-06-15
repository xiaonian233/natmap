package routermap

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"time"
)

const (
	pcpPort             = 5351
	pcpVersion          = 2
	pcpOpcodeMap        = 1
	pcpProtocolTCP byte = 6
	pcpProtocolUDP byte = 17
)

type pcpLease struct {
	gateway *net.UDPAddr
	cfg     Config
	proto   Protocol
	nonce   [12]byte
	mapping Mapping
}

func tryPCP(ctx context.Context, cfg Config, protocols []Protocol, gateways []*net.UDPAddr) []lease {
	leases := make([]lease, 0, len(protocols))
	mapped := make(map[Protocol]struct{}, len(protocols))
	for _, gateway := range gateways {
		for _, proto := range protocols {
			if _, ok := mapped[proto]; ok {
				continue
			}
			item := &pcpLease{gateway: gateway, cfg: cfg, proto: proto}
			if _, err := rand.Read(item.nonce[:]); err != nil {
				continue
			}
			attemptCtx, cancel := perAttemptContext(ctx, cfg.Timeout)
			err := item.Renew(attemptCtx)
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

func (l *pcpLease) Mapping() Mapping {
	return l.mapping
}

func (l *pcpLease) Renew(ctx context.Context) error {
	response, err := pcpRequest(ctx, l.gateway, buildPCPMapRequest(l.cfg, l.proto, l.nonce, l.cfg.LeaseDuration))
	if err != nil {
		return err
	}
	mapping, err := parsePCPMapResponse(response, l.cfg, l.proto, l.nonce)
	if err != nil {
		return err
	}
	l.mapping = mapping
	return nil
}

func (l *pcpLease) Delete(ctx context.Context) error {
	_, err := pcpRequest(ctx, l.gateway, buildPCPMapRequest(l.cfg, l.proto, l.nonce, 0))
	return err
}

func buildPCPMapRequest(cfg Config, proto Protocol, nonce [12]byte, lease time.Duration) []byte {
	packet := make([]byte, 60)
	packet[0] = pcpVersion
	packet[1] = pcpOpcodeMap
	binary.BigEndian.PutUint32(packet[4:8], uint32(lease.Seconds()))
	copy(packet[8:24], ipv4ToPCPAddress(cfg.LocalIP))
	copy(packet[24:36], nonce[:])
	packet[36] = pcpProtocolByte(proto)
	binary.BigEndian.PutUint16(packet[40:42], uint16(cfg.Port))
	binary.BigEndian.PutUint16(packet[42:44], uint16(cfg.Port))
	copy(packet[44:60], net.IPv6zero)
	return packet
}

func parsePCPMapResponse(packet []byte, cfg Config, proto Protocol, nonce [12]byte) (Mapping, error) {
	if len(packet) < 60 {
		return Mapping{}, fmt.Errorf("short PCP response: %d bytes", len(packet))
	}
	if packet[0] != pcpVersion || packet[1] != 0x80|pcpOpcodeMap {
		return Mapping{}, fmt.Errorf("unexpected PCP response header")
	}
	if packet[3] != 0 {
		return Mapping{}, fmt.Errorf("PCP result code %d", packet[3])
	}
	if string(packet[24:36]) != string(nonce[:]) {
		return Mapping{}, fmt.Errorf("PCP nonce mismatch")
	}
	if packet[36] != pcpProtocolByte(proto) {
		return Mapping{}, fmt.Errorf("PCP protocol mismatch")
	}
	internalPort := int(binary.BigEndian.Uint16(packet[40:42]))
	externalPort := int(binary.BigEndian.Uint16(packet[42:44]))
	if internalPort != cfg.Port || externalPort == 0 {
		return Mapping{}, fmt.Errorf("PCP mapped unexpected ports %d/%d", internalPort, externalPort)
	}
	externalIP := pcpAddressToIP(packet[44:60])
	if externalIP == nil {
		return Mapping{}, fmt.Errorf("PCP external address invalid")
	}
	return Mapping{
		Method:        "PCP",
		Protocol:      proto,
		InternalIP:    cloneIP(cfg.LocalIP),
		InternalPort:  cfg.Port,
		ExternalIP:    externalIP,
		ExternalPort:  externalPort,
		LeaseDuration: time.Duration(binary.BigEndian.Uint32(packet[4:8])) * time.Second,
	}, nil
}

func pcpRequest(ctx context.Context, gateway *net.UDPAddr, packet []byte) ([]byte, error) {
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

func pcpProtocolByte(proto Protocol) byte {
	if proto == ProtocolTCP {
		return pcpProtocolTCP
	}
	return pcpProtocolUDP
}

func ipv4ToPCPAddress(ip net.IP) []byte {
	out := make([]byte, net.IPv6len)
	copy(out[10:12], []byte{0xff, 0xff})
	copy(out[12:16], ip.To4())
	return out
}

func pcpAddressToIP(raw []byte) net.IP {
	if len(raw) != net.IPv6len {
		return nil
	}
	ip := net.IP(raw)
	if v4 := ip.To4(); v4 != nil {
		return cloneIP(v4)
	}
	return cloneIP(ip)
}
