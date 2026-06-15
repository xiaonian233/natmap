package routermap

import (
	"net"
)

func gatewayCandidates(localIP net.IP, routerHosts []string) []*net.UDPAddr {
	seen := make(map[string]struct{})
	out := make([]*net.UDPAddr, 0, len(routerHosts)+4)
	add := func(ip net.IP) {
		if ip == nil || ip.To4() == nil || ip.IsUnspecified() {
			return
		}
		key := ip.String()
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, &net.UDPAddr{IP: cloneIP(ip), Port: pcpPort})
	}

	for _, host := range routerHosts {
		if ip := net.ParseIP(host); ip != nil {
			add(ip)
		}
	}

	ip4 := localIP.To4()
	if ip4 != nil {
		add(net.IPv4(ip4[0], ip4[1], ip4[2], 1))
		add(net.IPv4(ip4[0], ip4[1], ip4[2], 254))
		if ip4[0] == 192 && ip4[1] == 168 {
			add(net.IPv4(192, 168, 1, 1))
			add(net.IPv4(192, 168, 0, 1))
		}
		if ip4[0] == 10 {
			add(net.IPv4(10, 0, 0, 1))
			add(net.IPv4(10, 0, 1, 1))
		}
		if ip4[0] == 172 && ip4[1] >= 16 && ip4[1] <= 31 {
			add(net.IPv4(ip4[0], ip4[1], 0, 1))
		}
	}

	return out
}

func cloneIP(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	out := make(net.IP, len(ip))
	copy(out, ip)
	return out
}
