package udpmap

import "testing"

func TestBuildDNSQuery(t *testing.T) {
	packet, err := buildDNSQuery()
	if err != nil {
		t.Fatalf("buildDNSQuery failed: %v", err)
	}
	if len(packet) < 12 {
		t.Fatalf("dns query too short: %d", len(packet))
	}
	if packet[2] != 0x01 || packet[3] != 0x00 {
		t.Fatalf("flags = %02x%02x, want 0100", packet[2], packet[3])
	}
	if packet[4] != 0x00 || packet[5] != 0x01 {
		t.Fatalf("question count = %02x%02x, want 0001", packet[4], packet[5])
	}
}
