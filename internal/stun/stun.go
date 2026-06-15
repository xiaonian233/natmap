// Package stun implements the small subset of RFC 5389 needed to discover a
// UDP NAT mapping from an existing UDP socket.
package stun

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
)

const (
	bindingRequest uint16 = 0x0001
	bindingSuccess uint16 = 0x0101
	mappedAddress  uint16 = 0x0001
	xorMappedAddr  uint16 = 0x0020
	magicCookie    uint32 = 0x2112A442
	headerSize            = 20
	ipv4Family     byte   = 0x01
)

// ErrNoMappedAddress is returned when a STUN response does not include an IPv4
// MAPPED-ADDRESS or XOR-MAPPED-ADDRESS attribute.
var ErrNoMappedAddress = errors.New("stun response does not contain an IPv4 mapped address")

// NewTransactionID returns a cryptographically random STUN transaction ID.
func NewTransactionID() ([12]byte, error) {
	var txID [12]byte
	if _, err := rand.Read(txID[:]); err != nil {
		return txID, fmt.Errorf("generate stun transaction id: %w", err)
	}
	return txID, nil
}

// BuildBindingRequest builds a STUN Binding Request with no attributes.
func BuildBindingRequest(txID [12]byte) []byte {
	packet := make([]byte, headerSize)
	binary.BigEndian.PutUint16(packet[0:2], bindingRequest)
	binary.BigEndian.PutUint16(packet[2:4], 0)
	binary.BigEndian.PutUint32(packet[4:8], magicCookie)
	copy(packet[8:20], txID[:])
	return packet
}

// TransactionID extracts a STUN transaction ID from packet if it looks like a
// RFC 5389 STUN message.
func TransactionID(packet []byte) ([12]byte, bool) {
	var txID [12]byte
	if len(packet) < headerSize {
		return txID, false
	}
	if packet[0]&0xC0 != 0 {
		return txID, false
	}
	if binary.BigEndian.Uint32(packet[4:8]) != magicCookie {
		return txID, false
	}
	msgLen := int(binary.BigEndian.Uint16(packet[2:4]))
	if msgLen%4 != 0 || headerSize+msgLen > len(packet) {
		return txID, false
	}
	copy(txID[:], packet[8:20])
	return txID, true
}

// ParseMappedAddress parses a STUN Binding Success Response and returns its
// public IPv4 address and port.
func ParseMappedAddress(packet []byte, expectedTxID [12]byte) (*net.UDPAddr, error) {
	if len(packet) < headerSize {
		return nil, fmt.Errorf("stun response too short: %d bytes", len(packet))
	}
	if msgType := binary.BigEndian.Uint16(packet[0:2]); msgType != bindingSuccess {
		return nil, fmt.Errorf("unexpected stun message type 0x%04x", msgType)
	}
	txID, ok := TransactionID(packet)
	if !ok {
		return nil, errors.New("invalid stun response header")
	}
	if txID != expectedTxID {
		return nil, errors.New("stun transaction id mismatch")
	}

	msgLen := int(binary.BigEndian.Uint16(packet[2:4]))
	end := headerSize + msgLen
	for pos := headerSize; pos+4 <= end; {
		attrType := binary.BigEndian.Uint16(packet[pos : pos+2])
		attrLen := int(binary.BigEndian.Uint16(packet[pos+2 : pos+4]))
		valueStart := pos + 4
		valueEnd := valueStart + attrLen
		if valueEnd > end {
			return nil, fmt.Errorf("stun attribute 0x%04x exceeds message length", attrType)
		}
		if attrType == xorMappedAddr || attrType == mappedAddress {
			addr, err := parseAddressAttribute(attrType, packet[valueStart:valueEnd])
			if err == nil {
				return addr, nil
			}
		}
		pos = valueEnd + padding(attrLen)
	}
	return nil, ErrNoMappedAddress
}

func parseAddressAttribute(attrType uint16, value []byte) (*net.UDPAddr, error) {
	if len(value) < 8 {
		return nil, fmt.Errorf("address attribute too short: %d bytes", len(value))
	}
	if value[1] != ipv4Family {
		return nil, fmt.Errorf("unsupported mapped address family: %d", value[1])
	}

	port := binary.BigEndian.Uint16(value[2:4])
	ipRaw := binary.BigEndian.Uint32(value[4:8])
	if attrType == xorMappedAddr {
		port ^= uint16(magicCookie >> 16)
		ipRaw ^= magicCookie
	}

	ip := make(net.IP, net.IPv4len)
	binary.BigEndian.PutUint32(ip, ipRaw)
	return &net.UDPAddr{IP: ip, Port: int(port)}, nil
}

func padding(length int) int {
	if rem := length % 4; rem != 0 {
		return 4 - rem
	}
	return 0
}
