package routermap

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	ssdpAddr                    = "239.255.255.250:1900"
	upnpWANIPConnectionService  = "urn:schemas-upnp-org:service:WANIPConnection:1"
	upnpWANPPPConnectionService = "urn:schemas-upnp-org:service:WANPPPConnection:1"
)

type upnpDevice struct {
	serviceType string
	controlURL  string
	httpClient  *http.Client
	externalIP  net.IP
}

type upnpLease struct {
	device upnpDevice
	cfg    Config
	proto  Protocol
}

func tryUPnP(ctx context.Context, cfg Config, protocols []Protocol) ([]lease, []string) {
	locations := discoverUPnPLocations(ctx, cfg.LocalIP)
	leases := make([]lease, 0, len(protocols))
	routerHosts := make([]string, 0, len(locations))
	mapped := make(map[Protocol]struct{}, len(protocols))

	for _, location := range locations {
		device, err := getUPnPDevice(ctx, location, cfg.Timeout)
		if err != nil {
			continue
		}
		if host := hostFromURL(device.controlURL); host != "" {
			routerHosts = append(routerHosts, host)
		}
		for _, proto := range protocols {
			if _, ok := mapped[proto]; ok {
				continue
			}
			item := &upnpLease{device: device, cfg: cfg, proto: proto}
			if err := item.Renew(ctx); err != nil {
				continue
			}
			leases = append(leases, item)
			mapped[proto] = struct{}{}
		}
	}
	return leases, routerHosts
}

func discoverUPnPLocations(ctx context.Context, localIP net.IP) []string {
	target, err := net.ResolveUDPAddr("udp4", ssdpAddr)
	if err != nil {
		return nil
	}
	conn, err := net.ListenUDP("udp4", upnpDiscoveryBindAddr(localIP))
	if err != nil {
		return nil
	}
	defer conn.Close()

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(defaultTimeout)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return nil
	}

	requests := []string{
		ssdpSearchRequest("urn:schemas-upnp-org:device:InternetGatewayDevice:1"),
		ssdpSearchRequest(upnpWANIPConnectionService),
		ssdpSearchRequest(upnpWANPPPConnectionService),
	}
	for _, request := range requests {
		if _, err := conn.WriteToUDP([]byte(request), target); err != nil {
			return nil
		}
	}

	locations := make([]string, 0, 4)
	seen := make(map[string]struct{})
	buf := make([]byte, 8192)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			break
		}
		location := parseSSDPHeader(string(buf[:n]), "location")
		if location == "" {
			continue
		}
		if _, ok := seen[location]; ok {
			continue
		}
		seen[location] = struct{}{}
		locations = append(locations, location)
	}
	return locations
}

func upnpDiscoveryBindAddr(localIP net.IP) *net.UDPAddr {
	bindIP := net.IPv4zero
	if ip4 := localIP.To4(); ip4 != nil && !localIP.IsUnspecified() {
		bindIP = ip4
	}
	return &net.UDPAddr{IP: bindIP, Port: 0}
}

func ssdpSearchRequest(searchTarget string) string {
	return strings.Join([]string{
		"M-SEARCH * HTTP/1.1",
		"HOST: 239.255.255.250:1900",
		"MAN: \"ssdp:discover\"",
		"MX: 1",
		"ST: " + searchTarget,
		"",
		"",
	}, "\r\n")
}

func parseSSDPHeader(message string, name string) string {
	want := strings.ToLower(name)
	for _, line := range strings.Split(message, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if strings.ToLower(strings.TrimSpace(key)) == want {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func getUPnPDevice(ctx context.Context, location string, timeout time.Duration) (upnpDevice, error) {
	client := &http.Client{Timeout: timeout}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return upnpDevice{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return upnpDevice{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return upnpDevice{}, fmt.Errorf("upnp device returned %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return upnpDevice{}, err
	}
	controlURL, serviceType, err := parseUPnPControlURL(location, body)
	if err != nil {
		return upnpDevice{}, err
	}
	device := upnpDevice{
		serviceType: serviceType,
		controlURL:  controlURL,
		httpClient:  client,
	}
	if external, err := device.getExternalIP(ctx); err == nil {
		device.externalIP = external
	}
	return device, nil
}

type rootDescription struct {
	URLBase string   `xml:"URLBase"`
	Device  upnpNode `xml:"device"`
}

type upnpNode struct {
	Services []upnpService `xml:"serviceList>service"`
	Devices  []upnpNode    `xml:"deviceList>device"`
}

type upnpService struct {
	ServiceType string `xml:"serviceType"`
	ControlURL  string `xml:"controlURL"`
}

func parseUPnPControlURL(location string, body []byte) (string, string, error) {
	var root rootDescription
	if err := xml.Unmarshal(body, &root); err != nil {
		return "", "", err
	}
	service, ok := findUPnPService(root.Device)
	if !ok {
		return "", "", fmt.Errorf("upnp WAN connection service not found")
	}

	base := strings.TrimSpace(root.URLBase)
	if base == "" {
		base = location
	}
	absolute, err := resolveURL(base, service.ControlURL)
	if err != nil {
		return "", "", err
	}
	return absolute, service.ServiceType, nil
}

func findUPnPService(node upnpNode) (upnpService, bool) {
	for _, service := range node.Services {
		switch strings.TrimSpace(service.ServiceType) {
		case upnpWANIPConnectionService, upnpWANPPPConnectionService:
			return service, true
		}
	}
	for _, child := range node.Devices {
		if service, ok := findUPnPService(child); ok {
			return service, true
		}
	}
	return upnpService{}, false
}

func resolveURL(baseText string, refText string) (string, error) {
	baseURL, err := url.Parse(baseText)
	if err != nil {
		return "", err
	}
	refURL, err := url.Parse(strings.TrimSpace(refText))
	if err != nil {
		return "", err
	}
	return baseURL.ResolveReference(refURL).String(), nil
}

func (d upnpDevice) getExternalIP(ctx context.Context) (net.IP, error) {
	body, err := d.call(ctx, "GetExternalIPAddress", nil)
	if err != nil {
		return nil, err
	}
	value := firstXMLValue(body, "NewExternalIPAddress")
	if value == "" {
		return nil, fmt.Errorf("upnp external ip missing")
	}
	ip := net.ParseIP(value)
	if ip == nil {
		return nil, fmt.Errorf("invalid upnp external ip %q", value)
	}
	return ip, nil
}

func (l *upnpLease) Mapping() Mapping {
	return Mapping{
		Method:        "UPnP",
		Protocol:      l.proto,
		InternalIP:    cloneIP(l.cfg.LocalIP),
		InternalPort:  l.cfg.Port,
		ExternalIP:    cloneIP(l.device.externalIP),
		ExternalPort:  l.cfg.Port,
		LeaseDuration: l.cfg.LeaseDuration,
	}
}

func (l *upnpLease) Renew(ctx context.Context) error {
	err := l.addPortMapping(ctx, int(l.cfg.LeaseDuration.Seconds()))
	if err == nil {
		return nil
	}
	// Some IGDv1 routers reject finite lease durations and only accept
	// permanent (0) mappings. Retry once with a permanent lease before giving
	// up so those routers still get a working mapping.
	if l.cfg.LeaseDuration > 0 {
		if permErr := l.addPortMapping(ctx, 0); permErr == nil {
			return nil
		}
	}
	return err
}

func (l *upnpLease) addPortMapping(ctx context.Context, leaseSeconds int) error {
	args := map[string]string{
		"NewRemoteHost":             "",
		"NewExternalPort":           strconv.Itoa(l.cfg.Port),
		"NewProtocol":               string(l.proto),
		"NewInternalPort":           strconv.Itoa(l.cfg.Port),
		"NewInternalClient":         l.cfg.LocalIP.String(),
		"NewEnabled":                "1",
		"NewPortMappingDescription": l.cfg.Description,
		"NewLeaseDuration":          strconv.Itoa(leaseSeconds),
	}
	_, err := l.device.call(ctx, "AddPortMapping", args)
	return err
}

func (l *upnpLease) Delete(ctx context.Context) error {
	args := map[string]string{
		"NewRemoteHost":   "",
		"NewExternalPort": strconv.Itoa(l.cfg.Port),
		"NewProtocol":     string(l.proto),
	}
	_, err := l.device.call(ctx, "DeletePortMapping", args)
	return err
}

func (d upnpDevice) call(ctx context.Context, action string, args map[string]string) ([]byte, error) {
	envelope := buildSOAPEnvelope(d.serviceType, action, args)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.controlURL, bytes.NewReader(envelope))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPAction", `"`+d.serviceType+`#`+action+`"`)
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("upnp %s failed: %s", action, compactXMLText(body))
	}
	return body, nil
}

func buildSOAPEnvelope(serviceType string, action string, args map[string]string) []byte {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0"?>`)
	b.WriteString(`<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">`)
	b.WriteString(`<s:Body>`)
	b.WriteString(`<u:`)
	b.WriteString(action)
	b.WriteString(` xmlns:u="`)
	b.WriteString(xmlEscape(serviceType))
	b.WriteString(`">`)
	order := []string{
		"NewRemoteHost",
		"NewExternalPort",
		"NewProtocol",
		"NewInternalPort",
		"NewInternalClient",
		"NewEnabled",
		"NewPortMappingDescription",
		"NewLeaseDuration",
	}
	for _, key := range order {
		value, ok := args[key]
		if !ok {
			continue
		}
		b.WriteString(`<`)
		b.WriteString(key)
		b.WriteString(`>`)
		b.WriteString(xmlEscape(value))
		b.WriteString(`</`)
		b.WriteString(key)
		b.WriteString(`>`)
	}
	b.WriteString(`</u:`)
	b.WriteString(action)
	b.WriteString(`></s:Body></s:Envelope>`)
	return []byte(b.String())
}

func firstXMLValue(body []byte, localName string) string {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name.Local != localName {
			continue
		}
		var value string
		if err := decoder.DecodeElement(&value, &start); err != nil {
			return ""
		}
		return strings.TrimSpace(value)
	}
}

func xmlEscape(value string) string {
	var b strings.Builder
	if err := xml.EscapeText(&b, []byte(value)); err != nil {
		return value
	}
	return b.String()
}

func compactXMLText(body []byte) string {
	text := strings.TrimSpace(string(body))
	if len(text) > 256 {
		return text[:256] + "..."
	}
	return text
}

func hostFromURL(text string) string {
	parsed, err := url.Parse(text)
	if err != nil {
		return ""
	}
	return parsed.Hostname()
}
