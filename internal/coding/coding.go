// Package coding provides little-endian binary encoding helpers and CRC32
// (Castagnoli) checksum utilities shared by WAL and SSTable framing.
package coding

import (
	"encoding/binary"
	"hash"
	"hash/crc32"
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the CRC32-C (Castagnoli) checksum of data.
func Checksum(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

// NewCRC32 returns a streaming CRC32-C (Castagnoli) hash.Hash32.
func NewCRC32() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

// PutUint32 writes v in little-endian order into dst (len >= 4).
func PutUint32(dst []byte, v uint32) {
	binary.LittleEndian.PutUint32(dst, v)
}

// Uint32 reads a little-endian uint32 from src (len >= 4).
func Uint32(src []byte) uint32 {
	return binary.LittleEndian.Uint32(src)
}

// AppendUint32 appends v in little-endian order to dst and returns the extended slice.
func AppendUint32(dst []byte, v uint32) []byte {
	return binary.LittleEndian.AppendUint32(dst, v)
}

// PutUint64 writes v in little-endian order into dst (len >= 8).
func PutUint64(dst []byte, v uint64) {
	binary.LittleEndian.PutUint64(dst, v)
}

// Uint64 reads a little-endian uint64 from src (len >= 8).
func Uint64(src []byte) uint64 {
	return binary.LittleEndian.Uint64(src)
}

// AppendUint64 appends v in little-endian order to dst and returns the extended slice.
func AppendUint64(dst []byte, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(dst, v)
}
