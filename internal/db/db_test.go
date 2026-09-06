package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/py-xis/flashdb/internal/wal"
)

func TestDBPutGetDeleteAndGetAt(t *testing.T) {
	d, err := Open(t.TempDir(), Config{SyncOnWrite: false})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = d.Close() }()

	seq1, err := d.Put("k1", []byte("v1"))
	if err != nil {
		t.Fatalf("Put v1 failed: %v", err)
	}
	seq2, err := d.Put("k1", []byte("v2"))
	if err != nil {
		t.Fatalf("Put v2 failed: %v", err)
	}
	seq3, err := d.Delete("k1")
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	seq4, err := d.Put("k1", []byte("v3"))
	if err != nil {
		t.Fatalf("Put v3 failed: %v", err)
	}

	if !(seq1 < seq2 && seq2 < seq3 && seq3 < seq4) {
		t.Fatalf("sequences not strictly increasing: %d, %d, %d, %d", seq1, seq2, seq3, seq4)
	}

	val, seq, found, err := d.Get("k1")
	if err != nil || !found || seq != seq4 || !bytes.Equal(val, []byte("v3")) {
		t.Fatalf("Get(\"k1\") = (%q, %d, %v, %v), want (\"v3\", %d, true, nil)", val, seq, found, err, seq4)
	}

	val, seq, found, err = d.GetAt("k1", seq1)
	if err != nil || !found || seq != seq1 || !bytes.Equal(val, []byte("v1")) {
		t.Fatalf("GetAt(seq1) = (%q, %d, %v, %v), want (\"v1\", %d, true, nil)", val, seq, found, err, seq1)
	}

	val, seq, found, err = d.GetAt("k1", seq2)
	if err != nil || !found || seq != seq2 || !bytes.Equal(val, []byte("v2")) {
		t.Fatalf("GetAt(seq2) = (%q, %d, %v, %v), want (\"v2\", %d, true, nil)", val, seq, found, err, seq2)
	}

	_, _, found, err = d.GetAt("k1", seq3)
	if err != nil || found {
		t.Fatalf("GetAt(seq3 tombstone) = (found=%v, err=%v), want (false, nil)", found, err)
	}
}

func TestDBFlushSSTableTombstoneAndRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		FlushThresholdBytes: 128,
		SyncOnWrite:         true,
		SparseIndexInterval: 3,
	}

	d, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	var firstSeq uint64
	for i := range 30 {
		key := fmt.Sprintf("key-%03d", i)
		val := fmt.Sprintf("value-payload-%03d", i)
		seq, err := d.Put(key, []byte(val))
		if err != nil {
			t.Fatalf("Put %s failed: %v", key, err)
		}
		if i == 0 {
			firstSeq = seq
		}
	}

	// Update and delete a key that has already been flushed to an older SSTable.
	updSeq, err := d.Put("key-000", []byte("updated-000"))
	if err != nil {
		t.Fatalf("update key-000 failed: %v", err)
	}
	delSeq, err := d.Delete("key-000")
	if err != nil {
		t.Fatalf("delete key-000 failed: %v", err)
	}

	// Verify at least one SSTable file was flushed.
	sstFiles, err := os.ReadDir(filepath.Join(dir, "sstable"))
	if err != nil || len(sstFiles) == 0 {
		t.Fatalf("expected flushed .sst files, got len=%d err=%v", len(sstFiles), err)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from disk and verify full state + MVCC history + monotonic seq.
	d2, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = d2.Close() }()

	if _, _, found, err := d2.Get("key-000"); err != nil || found {
		t.Fatalf("deleted key-000 resurrected after restart: found=%v err=%v", found, err)
	}
	if val, _, found, err := d2.GetAt("key-000", firstSeq); err != nil || !found || string(val) != "value-payload-000" {
		t.Fatalf("GetAt(key-000, firstSeq) = (%q, %v, %v), want value-payload-000", val, found, err)
	}
	if val, _, found, err := d2.GetAt("key-000", updSeq); err != nil || !found || string(val) != "updated-000" {
		t.Fatalf("GetAt(key-000, updSeq) = (%q, %v, %v), want updated-000", val, found, err)
	}

	for i := 1; i < 30; i++ {
		key := fmt.Sprintf("key-%03d", i)
		want := fmt.Sprintf("value-payload-%03d", i)
		val, _, found, err := d2.Get(key)
		if err != nil || !found || string(val) != want {
			t.Fatalf("Get(%s) after restart = (%q, %v, %v), want %q", key, val, found, err, want)
		}
	}

	nextSeq, err := d2.Put("after-restart", []byte("ok"))
	if err != nil {
		t.Fatalf("Put after restart failed: %v", err)
	}
	if nextSeq <= delSeq {
		t.Fatalf("nextSeq %d <= previous max seq %d", nextSeq, delSeq)
	}
}

func TestDBWatchPrefixBackpressureAndCancel(t *testing.T) {
	d, err := Open(t.TempDir(), Config{WatchBufferSize: 2})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = d.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	ch := d.Watch(ctx, "cfg/")

	// Slow subscriber must not stall writes even when buffer (2) fills up.
	slowCtx, slowCancel := context.WithCancel(context.Background())
	defer slowCancel()
	_ = d.Watch(slowCtx, "")

	if _, err := d.Put("other/x", []byte("ignored")); err != nil {
		t.Fatalf("Put other/x failed: %v", err)
	}
	seqA, err := d.Put("cfg/a", []byte("1"))
	if err != nil {
		t.Fatalf("Put cfg/a failed: %v", err)
	}
	seqDel, err := d.Delete("cfg/a")
	if err != nil {
		t.Fatalf("Delete cfg/a failed: %v", err)
	}

	ev1 := <-ch
	if ev1.Key != "cfg/a" || string(ev1.Value) != "1" || ev1.Seq != seqA || ev1.Type != wal.OpPut {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}
	ev2 := <-ch
	if ev2.Key != "cfg/a" || ev2.Seq != seqDel || ev2.Type != wal.OpDelete {
		t.Fatalf("unexpected ev2: %+v", ev2)
	}

	// Many writes with an unconsumed slow watcher must complete without blocking.
	for i := range 20 {
		if _, err := d.Put(fmt.Sprintf("bulk/%d", i), []byte("x")); err != nil {
			t.Fatalf("bulk Put %d failed: %v", i, err)
		}
	}

	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected watch channel to be closed after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch channel close")
	}
}

func TestDBCloseErrors(t *testing.T) {
	d, err := Open(t.TempDir(), Config{})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	ch := d.Watch(context.Background(), "")
	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	if _, ok := <-ch; ok {
		t.Fatal("expected watch channel to close when DB closes")
	}
	if _, err := d.Put("k", []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close err = %v, want ErrClosed", err)
	}
	if _, _, _, err := d.Get("k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close err = %v, want ErrClosed", err)
	}
}

func TestDBConcurrentRace(t *testing.T) {
	d, err := Open(t.TempDir(), Config{
		FlushThresholdBytes: 512,
		SyncOnWrite:         false,
		WatchBufferSize:     32,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = d.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var watchWG sync.WaitGroup
	for range 4 {
		ch := d.Watch(ctx, "k-")
		watchWG.Add(1)
		go func() {
			defer watchWG.Done()
			for range ch {
			}
		}()
	}

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 50 {
				key := fmt.Sprintf("k-%d-%d", id%4, i%10)
				if i%4 == 0 {
					if _, err := d.Delete(key); err != nil {
						t.Errorf("Delete %s: %v", key, err)
						return
					}
				} else {
					if _, err := d.Put(key, []byte("payload")); err != nil {
						t.Errorf("Put %s: %v", key, err)
						return
					}
				}
				if _, _, _, err := d.Get(key); err != nil {
					t.Errorf("Get %s: %v", key, err)
					return
				}
			}
		}(g)
	}

	wg.Wait()
	cancel()
	watchWG.Wait()
}
