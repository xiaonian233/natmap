package udpmap

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
)

func buildDNSQuery() ([]byte, error) {
	var id [2]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, fmt.Errorf("generate dns query id: %w", err)
	}

	query := make([]byte, 0, 64)
	query = append(query, id[:]...)
	query = binary.BigEndian.AppendUint16(query, 0x0100)
	query = binary.BigEndian.AppendUint16(query, 1)
	query = binary.BigEndian.AppendUint16(query, 0)
	query = binary.BigEndian.AppendUint16(query, 0)
	query = binary.BigEndian.AppendUint16(query, 0)
	query = appendDNSLabel(query, "keepalive")
	query = appendDNSLabel(query, "natmap")
	query = append(query, 0)
	query = binary.BigEndian.AppendUint16(query, 1)
	query = binary.BigEndian.AppendUint16(query, 1)
	return query, nil
}

func appendDNSLabel(packet []byte, label string) []byte {
	packet = append(packet, byte(len(label)))
	packet = append(packet, label...)
	return packet
}
