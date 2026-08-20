package memtable

import (
	"bytes"
	"sync"
	"testing"

	"github.com/py-xis/flashdb/internal/wal"
)

func TestMemTableZeroValueSafe(t *testing.T) {
	var m MemTable

	if got := m.SizeBytes(); got != 0 {
		t.Fatalf("SizeBytes() = %d, want 0", got)
	}
	if _, ok := m.Get("missing"); ok {
		t.Fatal("Get on empty MemTable returned ok=true, want false")
	}
	if _, ok := m.GetAt("missing", 10); ok {
		t.Fatal("GetAt on empty MemTable returned ok=true, want false")
	}
	if entries := m.Entries(); len(entries) != 0 {
		t.Fatalf("len(Entries()) = %d, want 0", len(entries))
	}

	// Writing to a zero-value MemTable should initialize the map without panicking.
	m.Put("k", []byte("v"), 1)
	got, ok := m.Get("k")
	if !ok || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("Get(\"k\") = (%q, %v), want (\"v\", true)", got, ok)
	}
}

func TestMemTablePutGetDelete(t *testing.T) {
	var m MemTable

	m.Put("user:1", []byte("alice"), 1)
	if val, ok := m.Get("user:1"); !ok || !bytes.Equal(val, []byte("alice")) {
		t.Fatalf("Get after Put = (%q, %v), want (\"alice\", true)", val, ok)
	}

	m.Put("user:1", []byte("bob"), 2)
	if val, ok := m.Get("user:1"); !ok || !bytes.Equal(val, []byte("bob")) {
		t.Fatalf("Get after update = (%q, %v), want (\"bob\", true)", val, ok)
	}

	m.Delete("user:1", 3)
	if val, ok := m.Get("user:1"); ok || val != nil {
		t.Fatalf("Get after Delete = (%q, %v), want (nil, false)", val, ok)
	}

	// Re-inserting after delete should resurrect the key at the newer seq.
	m.Put("user:1", []byte("charlie"), 4)
	if val, ok := m.Get("user:1"); !ok || !bytes.Equal(val, []byte("charlie")) {
		t.Fatalf("Get after re-Put = (%q, %v), want (\"charlie\", true)", val, ok)
	}
}

func TestMemTableGetAtMVCC(t *testing.T) {
	var m MemTable
	m.Put("k1", []byte("v1"), 2)
	m.Put("k1", []byte("v2"), 5)
	m.Delete("k1", 8)
	m.Put("k1", []byte("v3"), 12)

	tests := []struct {
		name     string
		key      string
		seq      uint64
		wantOK   bool
		wantSeq  uint64
		wantType wal.OpType
		wantVal  []byte
	}{
		{name: "missing key", key: "missing", seq: 100, wantOK: false},
		{name: "seq zero before first write", key: "k1", seq: 0, wantOK: false},
		{name: "seq before first write", key: "k1", seq: 1, wantOK: false},
		{name: "exact first put", key: "k1", seq: 2, wantOK: true, wantSeq: 2, wantType: wal.OpPut, wantVal: []byte("v1")},
		{name: "between first and second put", key: "k1", seq: 4, wantOK: true, wantSeq: 2, wantType: wal.OpPut, wantVal: []byte("v1")},
		{name: "exact second put", key: "k1", seq: 5, wantOK: true, wantSeq: 5, wantType: wal.OpPut, wantVal: []byte("v2")},
		{name: "between second put and delete", key: "k1", seq: 7, wantOK: true, wantSeq: 5, wantType: wal.OpPut, wantVal: []byte("v2")},
		{name: "exact delete tombstone", key: "k1", seq: 8, wantOK: true, wantSeq: 8, wantType: wal.OpDelete, wantVal: nil},
		{name: "after delete before reput", key: "k1", seq: 11, wantOK: true, wantSeq: 8, wantType: wal.OpDelete, wantVal: nil},
		{name: "exact reput", key: "k1", seq: 12, wantOK: true, wantSeq: 12, wantType: wal.OpPut, wantVal: []byte("v3")},
		{name: "after latest write", key: "k1", seq: 99, wantOK: true, wantSeq: 12, wantType: wal.OpPut, wantVal: []byte("v3")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := m.GetAt(tc.key, tc.seq)
			if ok != tc.wantOK {
				t.Fatalf("GetAt(%q, %d) ok = %v, want %v", tc.key, tc.seq, ok, tc.wantOK)
			}
			if !tc.wantOK {
				return
			}
			if got.Seq != tc.wantSeq {
				t.Errorf("Seq = %d, want %d", got.Seq, tc.wantSeq)
			}
			if got.Type != tc.wantType {
				t.Errorf("Type = %v, want %v", got.Type, tc.wantType)
			}
			if !bytes.Equal(got.Value, tc.wantVal) {
				t.Errorf("Value = %q, want %q", got.Value, tc.wantVal)
			}
		})
	}
}

func TestMemTableOutOfOrderAndOverwriteSeq(t *testing.T) {
	var m MemTable

	// Insert out of sequence order.
	m.Put("k", []byte("ten"), 10)
	m.Put("k", []byte("four"), 4)
	m.Put("k", []byte("seven"), 7)

	for _, tc := range []struct {
		seq  uint64
		want string
	}{
		{4, "four"},
		{6, "four"},
		{7, "seven"},
		{9, "seven"},
		{10, "ten"},
	} {
		got, ok := m.GetAt("k", tc.seq)
		if !ok || string(got.Value) != tc.want {
			t.Fatalf("GetAt(\"k\", %d) = (%q, %v), want (%q, true)", tc.seq, got.Value, ok, tc.want)
		}
	}

	beforeSize := m.SizeBytes()
	// Overwrite seq=7 ("seven", 5B) with a longer value ("seventy-seven", 13B).
	m.Put("k", []byte("seventy-seven"), 7)
	wantSize := beforeSize - 5 + 13
	if m.SizeBytes() != wantSize {
		t.Fatalf("SizeBytes after overwrite = %d, want %d", m.SizeBytes(), wantSize)
	}

	got, ok := m.GetAt("k", 7)
	if !ok || string(got.Value) != "seventy-seven" {
		t.Fatalf("GetAt after overwrite = (%q, %v), want \"seventy-seven\"", got.Value, ok)
	}
}

func TestMemTableSizeBytes(t *testing.T) {
	var m MemTable

	m.Put("aa", []byte("1234"), 1) // +len("aa")=2 + len("1234")=4 + 9 = 15
	if got := m.SizeBytes(); got != 15 {
		t.Fatalf("SizeBytes after first Put = %d, want 15", got)
	}

	m.Put("aa", []byte("12"), 2) // existing key: +len("12")=2 + 9 = 11 -> 26
	if got := m.SizeBytes(); got != 26 {
		t.Fatalf("SizeBytes after second Put = %d, want 26", got)
	}

	m.Delete("aa", 3) // existing key tombstone: +0 + 9 = 9 -> 35
	if got := m.SizeBytes(); got != 35 {
		t.Fatalf("SizeBytes after Delete = %d, want 35", got)
	}
}

func TestMemTableEntriesOrderAndDefensiveCloning(t *testing.T) {
	var m MemTable

	buf := []byte("original")
	m.Put("charlie", buf, 1)
	// Mutating caller buffer must not affect MemTable.
	buf[0] = 'X'

	m.Put("alpha", []byte("a1"), 2)
	m.Put("alpha", []byte("a2"), 4)
	m.Delete("bravo", 3)

	entries := m.Entries()
	wantKeys := []string{"alpha", "bravo", "charlie"}
	if len(entries) != len(wantKeys) {
		t.Fatalf("len(Entries) = %d, want %d", len(entries), len(wantKeys))
	}
	for i, wantKey := range wantKeys {
		if entries[i].Key != wantKey {
			t.Errorf("entries[%d].Key = %q, want %q", i, entries[i].Key, wantKey)
		}
	}

	// Verify alpha's versions are newest-first (Seq descending).
	alphaVers := entries[0].Versions
	if len(alphaVers) != 2 || alphaVers[0].Seq != 4 || alphaVers[1].Seq != 2 {
		t.Fatalf("alpha versions = %+v, want Seq [4, 2]", alphaVers)
	}

	// Mutating slices returned by Entries, Get, and GetAt must not affect MemTable.
	entries[0].Versions[0].Value[0] = 'Z'
	entries[2].Versions[0].Value[0] = 'Y'

	gotGet, ok := m.Get("charlie")
	if !ok || string(gotGet) != "original" {
		t.Fatalf("Get(\"charlie\") = %q, want \"original\"", gotGet)
	}
	gotGet[0] = 'W'

	gotAt, ok := m.GetAt("alpha", 4)
	if !ok || string(gotAt.Value) != "a2" {
		t.Fatalf("GetAt(\"alpha\", 4) = %q, want \"a2\"", gotAt.Value)
	}
	gotAt.Value[0] = 'Q'

	finalVal, ok := m.Get("alpha")
	if !ok || string(finalVal) != "a2" {
		t.Fatalf("final Get(\"alpha\") = %q, want \"a2\"", finalVal)
	}
}

func TestMemTableConcurrentRace(t *testing.T) {
	var m MemTable
	const writers = 4
	const readers = 4
	const ops = 200

	var wg sync.WaitGroup
	wg.Add(writers + readers)

	for w := range writers {
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				seq := uint64(i*writers + id + 1)
				if i%5 == 0 {
					m.Delete("hot", seq)
				} else {
					m.Put("hot", []byte("val"), seq)
				}
			}
		}(w)
	}

	for range readers {
		go func() {
			defer wg.Done()
			for i := range ops {
				_, _ = m.Get("hot")
				_, _ = m.GetAt("hot", uint64(i+1))
				_ = m.SizeBytes()
				if i%25 == 0 {
					_ = m.Entries()
				}
			}
		}()
	}

	wg.Wait()
}
