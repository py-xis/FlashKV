// Package memtable implements a versioned in-memory table (MVCC) ordered by
// user key ascending and sequence number ascending.
package memtable

import (
	"bytes"
	"cmp"
	"io"
	"math"
	"slices"

	"github.com/py-xis/flashdb/internal/coding"
	"github.com/py-xis/flashdb/internal/wal"
)

const sequenceHeaderSize uint64 = 9

// Put inserts a new version of key with value at sequence number seq.
func (m *MemTable) Put(key string, value []byte, seq uint64) {
	m.insert(key, value, seq, wal.OpPut)
}

// Delete records a tombstone for key at sequence number seq.
func (m *MemTable) Delete(key string, seq uint64) {
	m.insert(key, nil, seq, wal.OpDelete)
}

func (m *MemTable) insert(key string, value []byte, seq uint64, op wal.OpType) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.data == nil {
		m.data = make(map[string][]ValueVersion)
	}

	entry := ValueVersion{
		Seq:   seq,
		Value: bytes.Clone(value),
		Type:  op,
	}

	versions, exists := m.data[key]
	if !exists {
		m.size += uint64(len(key))
	}

	idx, found := slices.BinarySearchFunc(versions, seq, func(v ValueVersion, target uint64) int {
		return cmp.Compare(v.Seq, target)
	})
	if found {
		m.size -= uint64(len(versions[idx].Value))
		m.size += uint64(len(value))
		versions[idx] = entry
		m.data[key] = versions
		return
	}

	m.data[key] = slices.Insert(versions, idx, entry)
	m.size += uint64(len(value)) + sequenceHeaderSize
}

// GetAt returns the newest version of key with Seq <= seq (including tombstones),
// or false if no version exists at or before seq.
func (m *MemTable) GetAt(key string, seq uint64) (ValueVersion, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.data == nil {
		return ValueVersion{}, false
	}

	versions, exists := m.data[key]
	if !exists {
		return ValueVersion{}, false
	}

	idx, found := slices.BinarySearchFunc(versions, seq, func(v ValueVersion, target uint64) int {
		return cmp.Compare(v.Seq, target)
	})
	if !found {
		if idx == 0 {
			return ValueVersion{}, false
		}
		idx--
	}

	v := versions[idx]
	v.Value = bytes.Clone(v.Value)
	return v, true
}

// Get returns the latest live value for key, or false if missing or deleted.
func (m *MemTable) Get(key string) ([]byte, bool) {
	v, ok := m.GetAt(key, math.MaxUint64)
	if !ok || v.Type == wal.OpDelete {
		return nil, false
	}
	return v.Value, true
}

func (m *MemTable) SizeBytes() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.size
}

func (m *MemTable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	entries := make([]Entry, 0, len(keys))
	for _, k := range keys {
		src := m.data[k]
		versions := make([]ValueVersion, 0, len(src))
		for i := len(src) - 1; i >= 0; i-- {
			v := src[i]
			v.Value = bytes.Clone(v.Value)
			versions = append(versions, v)
		}
		entries = append(entries, Entry{
			Key:      k,
			Versions: versions,
		})
	}

	return entries
}

func (m ValueVersion) Serialize() []byte {
	serValueVersion := make([]byte, 13+len(m.Value))

	coding.PutUint64(serValueVersion[0:8], m.Seq)
	serValueVersion[8] = byte(m.Type)
	coding.PutUint32(serValueVersion[9:13], uint32(len(m.Value)))
	copy(serValueVersion[13:], m.Value)

	return serValueVersion
}

func DeserializeValueVersion(src []byte) (ValueVersion, int, error) {
	if len(src) < 13 {
		return ValueVersion{}, 0, io.ErrUnexpectedEOF
	}

	seq := coding.Uint64(src[0:8])
	opType := wal.OpType(src[8])
	valLen := coding.Uint32(src[9:13])

	total := 13 + int(valLen)
	if int(valLen) < 0 || len(src) < total {
		return ValueVersion{}, 0, io.ErrUnexpectedEOF
	}

	var val []byte
	if valLen > 0 {
		val = bytes.Clone(src[13:total])
	}

	return ValueVersion{
		Seq:   seq,
		Value: val,
		Type:  opType,
	}, total, nil
}

func (e Entry) Serialize() []byte {
	var buf bytes.Buffer

	var hdr [8]byte
	coding.PutUint32(hdr[0:4], uint32(len(e.Key)))
	coding.PutUint32(hdr[4:8], uint32(len(e.Versions)))
	buf.Write(hdr[:])
	buf.WriteString(e.Key)

	for _, v := range e.Versions {
		buf.Write(v.Serialize())
	}
	return buf.Bytes()
}

func DeserializeEntry(src []byte) (Entry, int, error) {
	if len(src) < 8 {
		return Entry{}, 0, io.ErrUnexpectedEOF
	}

	keyLen := int(coding.Uint32(src[0:4]))
	numVersions := int(coding.Uint32(src[4:8]))
	offset := 8

	if keyLen < 0 || numVersions < 0 || len(src) < offset+keyLen {
		return Entry{}, 0, io.ErrUnexpectedEOF
	}

	key := string(src[offset : offset+keyLen])
	offset += keyLen

	versions := make([]ValueVersion, 0, numVersions)
	for range numVersions {
		v, n, err := DeserializeValueVersion(src[offset:])
		if err != nil {
			return Entry{}, 0, err
		}
		versions = append(versions, v)
		offset += n
	}

	return Entry{
		Key:      key,
		Versions: versions,
	}, offset, nil
}