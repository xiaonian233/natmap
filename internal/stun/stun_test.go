package stun

import (
	"encoding/binary"
	"errors"
	"net"
	"testing"
)

func TestParseMappedAddressXORIPv4(t *testing.T) {
	txID := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	packet := bindingResponse(txID, xorMappedAddr, "203.0.113.7", 45678)

	got, err := ParseMappedAddress(packet, txID)
	if err != nil {
		t.Fatalf("ParseMappedAddress failed: %v", err)
	}

	want := &net.UDPAddr{IP: net.ParseIP("203.0.113.7").To4(), Port: 45678}
	if !got.IP.Equal(want.IP) || got.Port != want.Port {
		t.Fatalf("mapped address = %s, want %s", got, want)
	}
}

func TestParseMappedAddressPlainIPv4(t *testing.T) {
	txID := [12]byte{12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
	packet := bindingResponse(txID, mappedAddress, "198.51.100.9", 32100)

	got, err := ParseMappedAddress(packet, txID)
	if err != nil {
		t.Fatalf("ParseMappedAddress failed: %v", err)
	}

	want := &net.UDPAddr{IP: net.ParseIP("198.51.100.9").To4(), Port: 32100}
	if !got.IP.Equal(want.IP) || got.Port != want.Port {
		t.Fatalf("mapped address = %s, want %s", got, want)
	}
}

func TestParseMappedAddressRejectsWrongTransaction(t *testing.T) {
	txID := [12]byte{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}
	packet := bindingResponse(txID, xorMappedAddr, "203.0.113.7", 45678)

	_, err := ParseMappedAddress(packet, [12]byte{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2})
	if err == nil {
		t.Fatal("expected transaction mismatch error")
	}
}

func TestParseMappedAddressWithoutAddress(t *testing.T) {
	txID := [12]byte{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3}
	packet := make([]byte, headerSize)
	binary.BigEndian.PutUint16(packet[0:2], bindingSuccess)
	binary.BigEndian.PutUint32(packet[4:8], magicCookie)
	copy(packet[8:20], txID[:])

	_, err := ParseMappedAddress(packet, txID)
	if !errors.Is(err, ErrNoMappedAddress) {
		t.Fatalf("error = %v, want ErrNoMappedAddress", err)
	}
}

func bindingResponse(txID [12]byte, attrType uint16, ipText string, port int) []byte {
	attr := make([]byte, 12)
	binary.BigEndian.PutUint16(attr[0:2], attrType)
	binary.BigEndian.PutUint16(attr[2:4], 8)
	attr[5] = ipv4Family

	ip := net.ParseIP(ipText).To4()
	ipRaw := binary.BigEndian.Uint32(ip)
	portRaw := uint16(port)
	if attrType == xorMappedAddr {
		ipRaw ^= magicCookie
		portRaw ^= uint16(magicCookie >> 16)
	}
	binary.BigEndian.PutUint16(attr[6:8], portRaw)
	binary.BigEndian.PutUint32(attr[8:12], ipRaw)

	packet := make([]byte, headerSize+len(attr))
	binary.BigEndian.PutUint16(packet[0:2], bindingSuccess)
	binary.BigEndian.PutUint16(packet[2:4], uint16(len(attr)))
	binary.BigEndian.PutUint32(packet[4:8], magicCookie)
	copy(packet[8:20], txID[:])
	copy(packet[20:], attr)
	return packet
}
