package schemareg

import (
	"encoding/binary"
	"fmt"
)

// WireFormatMagic is the Confluent wire-format magic byte.
const WireFormatMagic byte = 0x0

// Encode prefixes payload with the Confluent wire-format header:
// magic byte 0x00 followed by a big-endian uint32 schema id.
func Encode(schemaID int, payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = WireFormatMagic
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	copy(out[5:], payload)
	return out
}

// Decode splits a Confluent wire-format message into schema id and payload.
func Decode(data []byte) (int, []byte, error) {
	if len(data) < 5 {
		return 0, nil, fmt.Errorf("wire format: message too short (%d bytes)", len(data))
	}
	if data[0] != WireFormatMagic {
		return 0, nil, fmt.Errorf("wire format: unknown magic byte 0x%02x", data[0])
	}
	id := int(binary.BigEndian.Uint32(data[1:5]))
	return id, data[5:], nil
}
