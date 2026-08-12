package wal

import (
	"errors"
	"fmt"
	"math"

	"github.com/py-xis/flashdb/internal/coding"
)

const (
	// frameHeaderSize is the fixed byte length of a WAL frame header:
	// CRC32 (4B) + Seq (8B) + Type (1B) + KeyLen (4B) + ValLen (4B).
	frameHeaderSize = 21
)

var (
	// ErrInvalidOpType is returned when encoding a record with an unknown OpType.
	ErrInvalidOpType = errors.New("wal: invalid op type")
	// ErrRecordTooLarge is returned when a key or value exceeds uint32 length.
	ErrRecordTooLarge = errors.New("wal: key or value exceeds uint32 max length")
	// ErrClosed is returned when operating on a closed WAL.
	ErrClosed = errors.New("wal: log is closed")
)

// OpType identifies the mutation recorded in a WAL frame.
type OpType byte

const (
	OpPut    OpType = 0x01
	OpDelete OpType = 0x02
)

// Valid reports whether op is a recognized WAL operation type.
func (op OpType) Valid() bool {
	return op == OpPut || op == OpDelete
}

// String returns a human-readable name for op.
func (op OpType) String() string {
	switch op {
	case OpPut:
		return "PUT"
	case OpDelete:
		return "DELETE"
	default:
		return fmt.Sprintf("UNKNOWN(0x%02x)", byte(op))
	}
}

// Record represents a single versioned mutation stored in the WAL.
type Record struct {
	Seq   uint64
	Type  OpType
	Key   []byte
	Value []byte
}

type frameHeader struct {
	crc    uint32
	seq    uint64
	opType OpType
	keyLen uint32
	valLen uint32
}

// encodeRecord serializes rec into a CRC32-C checksummed binary frame:
// [CRC32 (4B) | Seq (8B) | Type (1B) | KeyLen (4B) | ValLen (4B) | Key | Value].
func encodeRecord(rec Record) ([]byte, error) {
	if !rec.Type.Valid() {
		return nil, fmt.Errorf("%w: 0x%02x", ErrInvalidOpType, byte(rec.Type))
	}
	if len(rec.Key) > math.MaxUint32 || len(rec.Value) > math.MaxUint32 {
		return nil, ErrRecordTooLarge
	}

	buf := make([]byte, frameHeaderSize+len(rec.Key)+len(rec.Value))
	coding.PutUint64(buf[4:12], rec.Seq)
	buf[12] = byte(rec.Type)
	coding.PutUint32(buf[13:17], uint32(len(rec.Key)))
	coding.PutUint32(buf[17:21], uint32(len(rec.Value)))

	copy(buf[frameHeaderSize:], rec.Key)
	copy(buf[frameHeaderSize+len(rec.Key):], rec.Value)

	coding.PutUint32(buf[0:4], coding.Checksum(buf[4:]))
	return buf, nil
}

// decodeHeader parses a 21-byte slice into a frameHeader.
func decodeHeader(src []byte) frameHeader {
	return frameHeader{
		crc:    coding.Uint32(src[0:4]),
		seq:    coding.Uint64(src[4:12]),
		opType: OpType(src[12]),
		keyLen: coding.Uint32(src[13:17]),
		valLen: coding.Uint32(src[17:21]),
	}
}
