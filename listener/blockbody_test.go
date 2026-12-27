package listener

import "encoding/binary"

// blockBody builds a minimal BRC-144 block body, which a BRC-131 announce
// carries verbatim: the 80-byte header, TransactionCount, SizeInBytes and
// SubtreeCount (uint64 BE each), no subtree roots, the inline coinbase,
// Height and an empty coinbase BUMP. tag makes the coinbase distinct.
func blockBody(hdr [80]byte, tag byte) []byte {
	cb := []byte{1, 0, 0, 0, 1} // version, one input
	cb = append(cb, make([]byte, 32)...)
	cb = append(cb, 0xff, 0xff, 0xff, 0xff) // null outpoint index
	cb = append(cb, 1, tag)                 // one-byte script
	cb = append(cb, 0xff, 0xff, 0xff, 0xff) // sequence
	cb = append(cb, 1)                      // one output
	cb = append(cb, make([]byte, 8)...)     // value 0
	cb = append(cb, 0)                      // empty script
	cb = append(cb, 0, 0, 0, 0)             // lock time

	b := append([]byte{}, hdr[:]...)
	b = binary.BigEndian.AppendUint64(b, 1)               // TransactionCount
	b = binary.BigEndian.AppendUint64(b, uint64(len(cb))) // SizeInBytes
	b = binary.BigEndian.AppendUint64(b, 0)               // SubtreeCount
	b = append(b, cb...)
	b = binary.BigEndian.AppendUint64(b, 0)    // Height
	return binary.BigEndian.AppendUint64(b, 0) // CoinbaseBUMPLen
}
