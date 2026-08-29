package sstable

import (
	"io"
	"os"

	"github.com/py-xis/flashdb/internal/coding"
)

const (
	indexHeaderSize            = 12                 // KeyLen (4B) + Offset (8B)
	footerSize                 = 16                 // IndexOffset (8B) + MagicNumber (8B)
	sstableMagicNumber  uint64 = 0x464C534853535431 // "FLSHSST1"
	sstableDirPath             = "./data/sstable/"
	sstableFileSuffix          = ".sst"
	DefaultSparseIndexInterval = 200
)

// IndexEntry maps an indexed key to the byte offset of its first record in the Data Block.
type IndexEntry struct {
	Key    string
	Offset uint64
}

type SSTable struct {
	file        *os.File
	path        string
	name        string
	index       []IndexEntry
	indexOffset uint64
}

// Serialize encodes an IndexEntry as [KeyLen (4B) | Offset (8B) | Key Bytes].
func (i IndexEntry) Serialize() []byte {
	serIndexEntry := make([]byte, indexHeaderSize+len(i.Key))

	coding.PutUint32(serIndexEntry[0:4], uint32(len(i.Key)))
	coding.PutUint64(serIndexEntry[4:12], i.Offset)

	copy(serIndexEntry[indexHeaderSize:], i.Key)

	return serIndexEntry
}

// DeserializeIndexEntry decodes one IndexEntry from src and returns it along
// with the total number of bytes consumed.
func DeserializeIndexEntry(src []byte) (IndexEntry, int, error) {
	if len(src) < indexHeaderSize {
		return IndexEntry{}, 0, io.ErrUnexpectedEOF
	}

	keyLen := coding.Uint32(src[0:4])
	offset := coding.Uint64(src[4:12])

	total := indexHeaderSize + int(keyLen)
	if total < indexHeaderSize || len(src) < total {
		return IndexEntry{}, 0, io.ErrUnexpectedEOF
	}

	return IndexEntry{
		Key:    string(src[indexHeaderSize:total]),
		Offset: offset,
	}, total, nil
}

// SerializeIndex encodes a slice of IndexEntry as [Count (4B) | Entry_0 | Entry_1 | ...].
func SerializeIndexEntrySlice(entries []IndexEntry) []byte {
	totalSize := 4
	for _, e := range entries {
		totalSize += indexHeaderSize + len(e.Key)
	}

	buf := make([]byte, totalSize)
	coding.PutUint32(buf[0:4], uint32(len(entries)))

	pos := 4
	for _, e := range entries {
		encoded := e.Serialize()
		copy(buf[pos:], encoded)
		pos += len(encoded)
	}
	return buf
}

// DeserializeIndex decodes a sparse index block produced by SerializeIndex.
func DeserializeIndexEntrySlice(src []byte) ([]IndexEntry, error) {
	if len(src) < 4 {
		return nil, io.ErrUnexpectedEOF
	}

	count := coding.Uint32(src[0:4])
	maxPossible := (len(src) - 4) / indexHeaderSize
	if int(count) < 0 || int(count) > maxPossible {
		return nil, io.ErrUnexpectedEOF
	}

	entries := make([]IndexEntry, 0, count)
	offset := 4
	for range count {
		entry, n, err := DeserializeIndexEntry(src[offset:])
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
		offset += n
	}
	return entries, nil
}