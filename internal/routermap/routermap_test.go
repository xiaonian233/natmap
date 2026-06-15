package routermap

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseSSDPHeader(t *testing.T) {
	message := "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=120\r\nLOCATION: http://192.168.1.1/root.xml\r\n\r\n"
	if got := parseSSDPHeader(message, "location"); got != "http://192.168.1.1/root.xml" {
		t.Fatalf("location = %q", got)
	}
}

func TestParseUPnPControlURLFindsNestedWANService(t *testing.T) {
	body := []byte(`
<root>
  <URLBase>http://192.168.1.1:5431/base/</URLBase>
  <device>
    <deviceList>
      <device>
        <serviceList>
          <service>
            <serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
            <controlURL>/upnp/control/WANIPConn1</controlURL>
          </service>
        </serviceList>
      </device>
    </deviceList>
  </device>
</root>`)

	controlURL, serviceType, err := parseUPnPControlURL("http://192.168.1.1/root.xml", body)
	if err != nil {
		t.Fatalf("parseUPnPControlURL failed: %v", err)
	}
	if controlURL != "http://192.168.1.1:5431/upnp/control/WANIPConn1" {
		t.Fatalf("controlURL = %q", controlURL)
	}
	if serviceType != upnpWANIPConnectionService {
		t.Fatalf("serviceType = %q", serviceType)
	}
}

func TestBuildSOAPEnvelopeContainsPortMappingFields(t *testing.T) {
	body := string(buildSOAPEnvelope(upnpWANIPConnectionService, "AddPortMapping", map[string]string{
		"NewRemoteHost":             "",
		"NewExternalPort":           "25565",
		"NewProtocol":               "TCP",
		"NewInternalPort":           "25565",
		"NewInternalClient":         "192.168.1.20",
		"NewEnabled":                "1",
		"NewPortMappingDescription": "natmap",
		"NewLeaseDuration":          "3600",
	}))
	for _, want := range []string{
		`<u:AddPortMapping xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1">`,
		`<NewExternalPort>25565</NewExternalPort>`,
		`<NewProtocol>TCP</NewProtocol>`,
		`<NewInternalClient>192.168.1.20</NewInternalClient>`,
		`<NewLeaseDuration>3600</NewLeaseDuration>`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("SOAP body missing %q:\n%s", want, body)
		}
	}
}

func TestBuildAndParsePCPMapResponse(t *testing.T) {
	var nonce [12]byte
	copy(nonce[:], []byte("abcdefghijkl"))
	cfg := Config{
		LocalIP:       net.IPv4(192, 168, 1, 20),
		Port:          25565,
		LeaseDuration: time.Hour,
	}
	request := buildPCPMapRequest(cfg, ProtocolUDP, nonce, cfg.LeaseDuration)
	if len(request) != 60 {
		t.Fatalf("PCP request length = %d", len(request))
	}
	if request[0] != pcpVersion || request[1] != pcpOpcodeMap {
		t.Fatalf("unexpected PCP request header")
	}
	if request[36] != pcpProtocolUDP {
		t.Fatalf("PCP protocol byte = %d", request[36])
	}

	response := make([]byte, 60)
	response[0] = pcpVersion
	response[1] = 0x80 | pcpOpcodeMap
	binary.BigEndian.PutUint32(response[4:8], 3600)
	copy(response[24:36], nonce[:])
	response[36] = pcpProtocolUDP
	binary.BigEndian.PutUint16(response[40:42], 25565)
	binary.BigEndian.PutUint16(response[42:44], 25565)
	copy(response[44:60], ipv4ToPCPAddress(net.IPv4(203, 0, 113, 7)))

	mapping, err := parsePCPMapResponse(response, cfg, ProtocolUDP, nonce)
	if err != nil {
		t.Fatalf("parsePCPMapResponse failed: %v", err)
	}
	if mapping.Method != "PCP" || mapping.Protocol != ProtocolUDP {
		t.Fatalf("mapping = %+v", mapping)
	}
	if mapping.ExternalIP.String() != "203.0.113.7" || mapping.ExternalPort != 25565 {
		t.Fatalf("external = %s:%d", mapping.ExternalIP, mapping.ExternalPort)
	}
}

func TestParsePCPMapResponseRejectsUnexpectedInternalPort(t *testing.T) {
	var nonce [12]byte
	copy(nonce[:], []byte("abcdefghijkl"))
	cfg := Config{
		LocalIP:       net.IPv4(192, 168, 1, 20),
		Port:          25565,
		LeaseDuration: time.Hour,
	}
	response := make([]byte, 60)
	response[0] = pcpVersion
	response[1] = 0x80 | pcpOpcodeMap
	binary.BigEndian.PutUint32(response[4:8], 3600)
	copy(response[24:36], nonce[:])
	response[36] = pcpProtocolUDP
	binary.BigEndian.PutUint16(response[40:42], 19132)
	binary.BigEndian.PutUint16(response[42:44], 25565)
	copy(response[44:60], ipv4ToPCPAddress(net.IPv4(203, 0, 113, 7)))

	_, err := parsePCPMapResponse(response, cfg, ProtocolUDP, nonce)
	if err == nil {
		t.Fatal("expected unexpected port error")
	}
	if !strings.Contains(err.Error(), "unexpected ports") {
		t.Fatalf("error = %q, want unexpected ports", err)
	}
}

func TestPerAttemptContextUsesIndependentTimeout(t *testing.T) {
	parent, parentCancel := context.WithTimeout(context.Background(), time.Hour)
	defer parentCancel()

	first, firstCancel := perAttemptContext(parent, time.Millisecond)
	<-first.Done()
	firstCancel()

	if err := parent.Err(); err != nil {
		t.Fatalf("parent context ended after first attempt: %v", err)
	}
	second, secondCancel := perAttemptContext(parent, time.Hour)
	defer secondCancel()
	select {
	case <-second.Done():
		t.Fatal("second attempt inherited expired deadline")
	default:
	}
}

func TestUPnPDiscoveryBindAddrUsesConfiguredIPv4(t *testing.T) {
	addr := upnpDiscoveryBindAddr(net.IPv4(192, 168, 1, 20))
	if addr.Port != 0 || !addr.IP.Equal(net.IPv4(192, 168, 1, 20)) {
		t.Fatalf("bind addr = %s, want 192.168.1.20:0", addr)
	}
}

func TestUPnPDiscoveryBindAddrDefaultsToAllInterfaces(t *testing.T) {
	for _, ip := range []net.IP{nil, net.IPv4zero, net.ParseIP("::1")} {
		t.Run(fmt.Sprint(ip), func(t *testing.T) {
			addr := upnpDiscoveryBindAddr(ip)
			if addr.Port != 0 || !addr.IP.IsUnspecified() {
				t.Fatalf("bind addr = %s, want unspecified :0", addr)
			}
		})
	}
}

func TestBuildAndParseNATPMPMapResponse(t *testing.T) {
	cfg := Config{
		LocalIP:       net.IPv4(192, 168, 1, 20),
		Port:          25565,
		LeaseDuration: time.Hour,
	}
	request := buildNATPMPMapRequest(cfg, ProtocolTCP, cfg.LeaseDuration)
	if len(request) != 12 {
		t.Fatalf("NAT-PMP request length = %d", len(request))
	}
	if request[0] != natPMPVersion || request[1] != natPMPMapTCP {
		t.Fatalf("unexpected NAT-PMP request header")
	}

	response := make([]byte, natPMPMappingLength)
	response[0] = natPMPVersion
	response[1] = natPMPResponseMask | natPMPMapTCP
	binary.BigEndian.PutUint16(response[2:4], natPMPSuccess)
	binary.BigEndian.PutUint16(response[8:10], 25565)
	binary.BigEndian.PutUint16(response[10:12], 25565)
	binary.BigEndian.PutUint32(response[12:16], 3600)

	mapping, err := parseNATPMPMapResponse(response, cfg, ProtocolTCP, net.IPv4(203, 0, 113, 8))
	if err != nil {
		t.Fatalf("parseNATPMPMapResponse failed: %v", err)
	}
	if mapping.Method != "NAT-PMP" || mapping.Protocol != ProtocolTCP {
		t.Fatalf("mapping = %+v", mapping)
	}
	if mapping.ExternalIP.String() != "203.0.113.8" || mapping.ExternalPort != 25565 {
		t.Fatalf("external = %s:%d", mapping.ExternalIP, mapping.ExternalPort)
	}
}

func TestGatewayCandidatesUsesRouterHostsAndLANDefaults(t *testing.T) {
	got := gatewayCandidates(net.IPv4(192, 168, 50, 20), []string{"192.168.50.254", "router.local"})
	asText := make([]string, 0, len(got))
	for _, addr := range got {
		asText = append(asText, addr.String())
	}
	line := strings.Join(asText, ",")
	for _, want := range []string{"192.168.50.1:5351", "192.168.50.254:5351", "192.168.1.1:5351", "192.168.0.1:5351"} {
		if !strings.Contains(line, want) {
			t.Fatalf("gateway candidates %q missing %s", line, want)
		}
	}
	if len(got) == 0 || got[0].String() != "192.168.50.254:5351" {
		t.Fatalf("first gateway candidate = %v, want discovered router host first", got)
	}
}

func TestLogMapping(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	logMapping(logger, Mapping{
		Method:       "UPnP",
		Protocol:     ProtocolTCP,
		InternalIP:   net.IPv4(192, 168, 1, 20),
		InternalPort: 25565,
		ExternalIP:   net.IPv4(203, 0, 113, 7),
		ExternalPort: 25565,
	})
	want := "router mapped: tcp://203.0.113.7:25565 -> tcp://192.168.1.20:25565 (TCP/UPnP)\n"
	if got := buf.String(); got != want {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

type fakeLease struct {
	mapping Mapping
}

func (f fakeLease) Mapping() Mapping            { return f.mapping }
func (f fakeLease) Renew(context.Context) error { return nil }
func (f fakeLease) Delete(context.Context) error {
	return nil
}

func TestRenewIntervalUsesShortestGrantedLease(t *testing.T) {
	leases := []lease{
		fakeLease{mapping: Mapping{LeaseDuration: time.Hour}},
		fakeLease{mapping: Mapping{LeaseDuration: 120 * time.Second}},
	}
	if got := renewInterval(leases, time.Hour); got != 60*time.Second {
		t.Fatalf("renewInterval = %s, want 60s", got)
	}
}

func TestRenewIntervalFallsBackToRequestedWhenLifetimeUnknown(t *testing.T) {
	leases := []lease{
		fakeLease{mapping: Mapping{LeaseDuration: 0}},
	}
	if got := renewInterval(leases, time.Hour); got != 30*time.Minute {
		t.Fatalf("renewInterval = %s, want 30m", got)
	}
}

func TestRenewIntervalAppliesFloorForShortLeases(t *testing.T) {
	leases := []lease{
		fakeLease{mapping: Mapping{LeaseDuration: 10 * time.Second}},
	}
	if got := renewInterval(leases, time.Hour); got != minRenewInterval {
		t.Fatalf("renewInterval = %s, want %s", got, minRenewInterval)
	}
}

type countingLease struct {
	mapping  Mapping
	renewErr error
	renews   int
}

func (c *countingLease) Mapping() Mapping             { return c.mapping }
func (c *countingLease) Delete(context.Context) error { return nil }
func (c *countingLease) Renew(context.Context) error {
	c.renews++
	return c.renewErr
}

func TestRenewLeasesRenewsAllDespiteFailure(t *testing.T) {
	failing := &countingLease{renewErr: errors.New("boom")}
	healthy := &countingLease{}

	err := renewLeases(context.Background(), []lease{failing, healthy}, time.Second)
	if err == nil {
		t.Fatal("expected joined error when a lease fails to renew")
	}
	if failing.renews != 1 {
		t.Fatalf("failing lease renews = %d, want 1", failing.renews)
	}
	if healthy.renews != 1 {
		t.Fatalf("healthy lease was starved by the failing one: renews = %d, want 1", healthy.renews)
	}
}

func TestRenewLeasesSucceedsWhenAllRenew(t *testing.T) {
	leases := []lease{&countingLease{}, &countingLease{}}
	if err := renewLeases(context.Background(), leases, time.Second); err != nil {
		t.Fatalf("renewLeases returned error when all leases renew: %v", err)
	}
}

func TestUPnPLeaseRetriesWithPermanentLease(t *testing.T) {
	var mu sync.Mutex
	var seenLeases []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body", http.StatusBadRequest)
			return
		}
		lease := firstXMLValue(body, "NewLeaseDuration")
		mu.Lock()
		seenLeases = append(seenLeases, lease)
		mu.Unlock()

		// Reject any finite lease, like an IGDv1 router that only supports
		// permanent mappings.
		if lease != "0" {
			http.Error(w, "<s:Fault>OnlyPermanentLeasesSupported</s:Fault>", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><s:Envelope><s:Body><u:AddPortMappingResponse></u:AddPortMappingResponse></s:Body></s:Envelope>`))
	}))
	defer server.Close()

	l := &upnpLease{
		device: upnpDevice{
			serviceType: upnpWANIPConnectionService,
			controlURL:  server.URL,
			httpClient:  server.Client(),
		},
		cfg: Config{
			Port:          25565,
			LocalIP:       net.IPv4(192, 168, 1, 20),
			LeaseDuration: time.Hour,
			Description:   "natmap",
		},
		proto: ProtocolTCP,
	}

	if err := l.Renew(context.Background()); err != nil {
		t.Fatalf("Renew failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenLeases) != 2 {
		t.Fatalf("AddPortMapping calls = %d (%v), want 2", len(seenLeases), seenLeases)
	}
	if seenLeases[0] != "3600" || seenLeases[1] != "0" {
		t.Fatalf("lease sequence = %v, want [3600 0]", seenLeases)
	}
}

func TestUPnPLeaseReturnsErrorWhenPermanentAlsoFails(t *testing.T) {
	var calls int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		http.Error(w, "<s:Fault>ActionFailed</s:Fault>", http.StatusInternalServerError)
	}))
	defer server.Close()

	l := &upnpLease{
		device: upnpDevice{
			serviceType: upnpWANIPConnectionService,
			controlURL:  server.URL,
			httpClient:  server.Client(),
		},
		cfg: Config{
			Port:          25565,
			LocalIP:       net.IPv4(192, 168, 1, 20),
			LeaseDuration: time.Hour,
			Description:   "natmap",
		},
		proto: ProtocolTCP,
	}

	if err := l.Renew(context.Background()); err == nil {
		t.Fatal("expected error when both finite and permanent leases fail")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Fatalf("AddPortMapping calls = %d, want 2 (finite then permanent)", calls)
	}
}
