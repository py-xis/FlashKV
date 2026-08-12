package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/py-xis/flashdb/internal/coding"
)

func TestOpenCreatesSubdirAndRecoversEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal", "000001.wal")

	w, err := Open(path, true)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = w.Close() }()

	if w.Path() != path {
		t.Fatalf("Path() = %q, want %q", w.Path(), path)
	}
	if w.Offset() != 0 {
		t.Fatalf("Offset() = %d, want 0", w.Offset())
	}

	recs, err := w.Recover()
	if err != nil {
		t.Fatalf("Recover on empty WAL failed: %v", err)
	}
	if len(recs) != 0 {
		t.Fatalf("len(recs) = %d, want 0", len(recs))
	}
}

func TestAppendAndRecoverRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal", "000001.wal")

	w, err := Open(path, true)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	want := []Record{
		{Seq: 1, Type: OpPut, Key: []byte("alpha"), Value: []byte("one")},
		{Seq: 2, Type: OpPut, Key: []byte("beta"), Value: []byte{0x00, 0xff, 0x10}},
		{Seq: 3, Type: OpDelete, Key: []byte("alpha"), Value: nil},
		{Seq: 4, Type: OpPut, Key: []byte("empty"), Value: nil},
	}

	var expectedOffset int64
	for i, rec := range want {
		off, err := w.Append(rec)
		if err != nil {
			t.Fatalf("Append[%d] failed: %v", i, err)
		}
		if off != expectedOffset {
			t.Fatalf("Append[%d] offset = %d, want %d", i, off, expectedOffset)
		}
		expectedOffset += int64(frameHeaderSize + len(rec.Key) + len(rec.Value))
	}

	if w.Offset() != expectedOffset {
		t.Fatalf("Offset() = %d, want %d", w.Offset(), expectedOffset)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	got, err := Recover(path)
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	assertRecordsEqual(t, got, want)
}

func TestRecoverTruncatesTornAndCorruptedTail(t *testing.T) {
	baseRecords := []Record{
		{Seq: 1, Type: OpPut, Key: []byte("k1"), Value: []byte("val-1")},
		{Seq: 2, Type: OpPut, Key: []byte("k2"), Value: []byte("val-2")},
	}

	tests := []struct {
		name      string
		corruptFn func(t *testing.T, f *os.File, validEnd int64)
	}{
		{
			name: "torn header at tail",
			corruptFn: func(t *testing.T, f *os.File, _ int64) {
				t.Helper()
				if _, err := f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03}); err != nil {
					t.Fatalf("write torn header: %v", err)
				}
			},
		},
		{
			name: "torn payload at tail",
			corruptFn: func(t *testing.T, f *os.File, _ int64) {
				t.Helper()
				frame, err := encodeRecord(Record{
					Seq:   3,
					Type:  OpPut,
					Key:   []byte("k3"),
					Value: []byte("this-value-will-be-cut-in-half"),
				})
				if err != nil {
					t.Fatalf("encodeRecord: %v", err)
				}
				if _, err := f.Write(frame[:len(frame)-12]); err != nil {
					t.Fatalf("write torn payload: %v", err)
				}
			},
		},
		{
			name: "bit flip in payload (CRC mismatch)",
			corruptFn: func(t *testing.T, f *os.File, _ int64) {
				t.Helper()
				frame, err := encodeRecord(Record{
					Seq:   3,
					Type:  OpPut,
					Key:   []byte("k3"),
					Value: []byte("corrupt-me"),
				})
				if err != nil {
					t.Fatalf("encodeRecord: %v", err)
				}
				frame[len(frame)-1] ^= 0xff
				if _, err := f.Write(frame); err != nil {
					t.Fatalf("write corrupted frame: %v", err)
				}
			},
		},
		{
			name: "invalid op type in tail",
			corruptFn: func(t *testing.T, f *os.File, _ int64) {
				t.Helper()
				frame, err := encodeRecord(Record{
					Seq:   3,
					Type:  OpPut,
					Key:   []byte("k3"),
					Value: []byte("v3"),
				})
				if err != nil {
					t.Fatalf("encodeRecord: %v", err)
				}
				frame[12] = 0x7f
				coding.PutUint32(frame[0:4], coding.Checksum(frame[4:]))
				if _, err := f.Write(frame); err != nil {
					t.Fatalf("write bad op frame: %v", err)
				}
			},
		},
		{
			name: "absurd length in corrupted header (no OOM)",
			corruptFn: func(t *testing.T, f *os.File, _ int64) {
				t.Helper()
				var hdr [frameHeaderSize]byte
				coding.PutUint64(hdr[4:12], 3)
				hdr[12] = byte(OpPut)
				coding.PutUint32(hdr[13:17], 0xffffffff)
				coding.PutUint32(hdr[17:21], 0xffffffff)
				coding.PutUint32(hdr[0:4], coding.Checksum(hdr[4:]))
				if _, err := f.Write(hdr[:]); err != nil {
					t.Fatalf("write absurd header: %v", err)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal", "000001.wal")

			w, err := Open(path, false)
			if err != nil {
				t.Fatalf("Open failed: %v", err)
			}
			for _, rec := range baseRecords {
				if _, err := w.Append(rec); err != nil {
					t.Fatalf("Append failed: %v", err)
				}
			}
			validEnd := w.Offset()
			if err := w.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}

			raw, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				t.Fatalf("OpenFile failed: %v", err)
			}
			tc.corruptFn(t, raw, validEnd)
			if err := raw.Close(); err != nil {
				t.Fatalf("raw Close failed: %v", err)
			}

			// Reopen, recover (truncating torn tail), and verify subsequent Append works.
			w2, err := Open(path, true)
			if err != nil {
				t.Fatalf("reopen failed: %v", err)
			}
			defer func() { _ = w2.Close() }()

			got, err := w2.Recover()
			if err != nil {
				t.Fatalf("Recover failed: %v", err)
			}
			assertRecordsEqual(t, got, baseRecords)

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat failed: %v", err)
			}
			if info.Size() != validEnd {
				t.Fatalf("file size after Recover = %d, want %d", info.Size(), validEnd)
			}
			if w2.Offset() != validEnd {
				t.Fatalf("Offset() after Recover = %d, want %d", w2.Offset(), validEnd)
			}

			next := Record{Seq: 3, Type: OpPut, Key: []byte("k3"), Value: []byte("after-recovery")}
			off, err := w2.Append(next)
			if err != nil {
				t.Fatalf("Append after Recover failed: %v", err)
			}
			if off != validEnd {
				t.Fatalf("Append after Recover offset = %d, want %d", off, validEnd)
			}
			if err := w2.Close(); err != nil {
				t.Fatalf("w2 Close failed: %v", err)
			}

			finalGot, err := Recover(path)
			if err != nil {
				t.Fatalf("final Recover failed: %v", err)
			}
			assertRecordsEqual(t, finalGot, append(baseRecords, next))
		})
	}
}

func TestWALErrorCases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal", "000001.wal")
	w, err := Open(path, false)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if _, err := w.Append(Record{Seq: 1, Type: OpType(0x99), Key: []byte("k")}); !errors.Is(err, ErrInvalidOpType) {
		t.Fatalf("expected ErrInvalidOpType, got %v", err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Closing twice should be safe.
	if err := w.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	if _, err := w.Append(Record{Seq: 1, Type: OpPut, Key: []byte("k")}); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Append, got %v", err)
	}
	if _, err := w.Recover(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Recover, got %v", err)
	}
	if err := w.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Sync, got %v", err)
	}
}

func TestWALConcurrentAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal", "000001.wal")
	w, err := Open(path, false)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	const workers = 8
	const perWorker = 50

	var wg sync.WaitGroup
	wg.Add(workers)
	for g := range workers {
		go func(workerID int) {
			defer wg.Done()
			for i := range perWorker {
				seq := uint64(workerID*perWorker + i + 1)
				if _, err := w.Append(Record{
					Seq:   seq,
					Type:  OpPut,
					Key:   []byte("key"),
					Value: []byte("val"),
				}); err != nil {
					t.Errorf("Append seq %d failed: %v", seq, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	recs, err := Recover(path)
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	if len(recs) != workers*perWorker {
		t.Fatalf("recovered %d records, want %d", len(recs), workers*perWorker)
	}
}

func assertRecordsEqual(t *testing.T, got, want []Record) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len(records) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Seq != want[i].Seq {
			t.Errorf("record[%d].Seq = %d, want %d", i, got[i].Seq, want[i].Seq)
		}
		if got[i].Type != want[i].Type {
			t.Errorf("record[%d].Type = %v, want %v", i, got[i].Type, want[i].Type)
		}
		if !bytes.Equal(got[i].Key, want[i].Key) {
			t.Errorf("record[%d].Key = %q, want %q", i, got[i].Key, want[i].Key)
		}
		if !bytes.Equal(got[i].Value, want[i].Value) {
			t.Errorf("record[%d].Value = %q, want %q", i, got[i].Value, want[i].Value)
		}
	}
}
