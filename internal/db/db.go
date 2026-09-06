// Package db orchestrates the WAL, active MemTable, immutable SSTables,
// sequence generation, flush lifecycle, and prefix Watch fan-out.
package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/py-xis/flashdb/internal/memtable"
	"github.com/py-xis/flashdb/internal/sstable"
	"github.com/py-xis/flashdb/internal/wal"
)

// Open initializes or recovers a FlashDB instance rooted at dir.
func Open(dir string, cfg Config) (*DB, error) {
	flushThreshold := cfg.FlushThresholdBytes
	if flushThreshold == 0 {
		flushThreshold = defaultFlushThresholdBytes
	}
	watchBufSize := cfg.WatchBufferSize
	if watchBufSize <= 0 {
		watchBufSize = defaultWatchBufferSize
	}

	walDir := filepath.Join(dir, "wal")
	sstDir := filepath.Join(dir, "sstable")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return nil, fmt.Errorf("create wal dir: %w", err)
	}
	if err := os.MkdirAll(sstDir, 0o755); err != nil {
		return nil, fmt.Errorf("create sstable dir: %w", err)
	}

	sstables, maxSeq, err := loadSSTables(sstDir)
	if err != nil {
		return nil, err
	}

	mem := &memtable.MemTable{}
	activeWAL, walID, walMaxSeq, err := recoverWALs(walDir, cfg.SyncOnWrite, mem)
	if err != nil {
		for _, sst := range sstables {
			_ = sst.Close()
		}
		return nil, err
	}
	if walMaxSeq > maxSeq {
		maxSeq = walMaxSeq
	}

	d := &DB{
		dir:                 dir,
		walDir:              walDir,
		sstDir:              sstDir,
		flushThreshold:      flushThreshold,
		syncOnWrite:         cfg.SyncOnWrite,
		watchBufSize:        watchBufSize,
		sparseIndexInterval: cfg.SparseIndexInterval,
		wal:                 activeWAL,
		walID:               walID,
		mem:                 mem,
		sstables:            sstables,
		done:                make(chan struct{}),
		watchers:            make(map[uint64]*watcher),
	}
	d.seq.Store(maxSeq)
	return d, nil
}

// Put stores value under key and returns its assigned sequence number.
func (d *DB) Put(key string, value []byte) (uint64, error) {
	return d.write(key, value, wal.OpPut)
}

// Delete writes a tombstone for key and returns its assigned sequence number.
func (d *DB) Delete(key string) (uint64, error) {
	return d.write(key, nil, wal.OpDelete)
}

func (d *DB) write(key string, value []byte, op wal.OpType) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return 0, ErrClosed
	}

	seq := d.seq.Add(1)
	if _, err := d.wal.Append(wal.Record{
		Seq:   seq,
		Type:  op,
		Key:   []byte(key),
		Value: value,
	}); err != nil {
		return 0, fmt.Errorf("append wal: %w", err)
	}

	if op == wal.OpDelete {
		d.mem.Delete(key, seq)
	} else {
		d.mem.Put(key, value, seq)
	}

	if d.mem.SizeBytes() >= d.flushThreshold {
		if err := d.flushLocked(); err != nil {
			return 0, err
		}
	}

	d.notifyWatchers(WatchEvent{
		Key:   key,
		Value: bytes.Clone(value),
		Seq:   seq,
		Type:  op,
	})
	return seq, nil
}

// Get returns the latest live value and sequence number for key.
func (d *DB) Get(key string) ([]byte, uint64, bool, error) {
	return d.GetAt(key, math.MaxUint64)
}

// GetAt returns the value and sequence number of key as of targetSeq.
func (d *DB) GetAt(key string, targetSeq uint64) ([]byte, uint64, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if d.closed {
		return nil, 0, false, ErrClosed
	}

	if v, ok := d.mem.GetAt(key, targetSeq); ok {
		if v.Type == wal.OpDelete {
			return nil, 0, false, nil
		}
		return v.Value, v.Seq, true, nil
	}

	for i := len(d.sstables) - 1; i >= 0; i-- {
		v, ok, err := d.sstables[i].GetAt(key, targetSeq)
		if err != nil {
			return nil, 0, false, err
		}
		if ok {
			if v.Type == wal.OpDelete {
				return nil, 0, false, nil
			}
			return v.Value, v.Seq, true, nil
		}
	}

	return nil, 0, false, nil
}

// Watch subscribes to live Put/Delete events whose keys match prefix.
// The returned channel closes automatically when ctx is canceled or DB closes.
func (d *DB) Watch(ctx context.Context, prefix string) <-chan WatchEvent {
	ch := make(chan WatchEvent, d.watchBufSize)

	d.watchMu.Lock()
	if d.closed || ctx.Err() != nil {
		d.watchMu.Unlock()
		close(ch)
		return ch
	}
	d.nextWatchID++
	id := d.nextWatchID
	d.watchers[id] = &watcher{prefix: prefix, ch: ch}
	d.watchMu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
		case <-d.done:
		}
		d.watchMu.Lock()
		if w, ok := d.watchers[id]; ok {
			delete(d.watchers, id)
			close(w.ch)
		}
		d.watchMu.Unlock()
	}()

	return ch
}

// Close closes all watchers, the active WAL, and all open SSTables.
func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return nil
	}

	d.watchMu.Lock()
	d.closed = true
	close(d.done)
	for id, w := range d.watchers {
		delete(d.watchers, id)
		close(w.ch)
	}
	d.watchMu.Unlock()

	var errs []error
	if d.wal != nil {
		if err := d.wal.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, sst := range d.sstables {
		if err := sst.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (d *DB) flushLocked() error {
	entries := d.mem.Entries()
	if len(entries) == 0 {
		return nil
	}

	sst, err := sstable.CreateSSTableFile(d.sstDir)
	if err != nil {
		return fmt.Errorf("create sstable: %w", err)
	}
	if err := sst.Write(entries, d.sparseIndexInterval); err != nil {
		_ = sst.Close()
		_ = os.Remove(sst.Path())
		return fmt.Errorf("write sstable: %w", err)
	}

	nextWALID := d.walID + 1
	newWAL, err := wal.Open(walFilePath(d.walDir, nextWALID), d.syncOnWrite)
	if err != nil {
		_ = sst.Close()
		return fmt.Errorf("rotate wal: %w", err)
	}

	oldWAL := d.wal
	d.sstables = append(d.sstables, sst)
	d.wal = newWAL
	d.walID = nextWALID
	d.mem = &memtable.MemTable{}

	if oldWAL != nil {
		oldPath := oldWAL.Path()
		_ = oldWAL.Close()
		_ = os.Remove(oldPath)
	}
	return nil
}

func (d *DB) notifyWatchers(ev WatchEvent) {
	d.watchMu.Lock()
	defer d.watchMu.Unlock()

	for _, w := range d.watchers {
		if !strings.HasPrefix(ev.Key, w.prefix) {
			continue
		}
		select {
		case w.ch <- ev:
		default:
		}
	}
}

func loadSSTables(sstDir string) ([]*sstable.SSTable, uint64, error) {
	files, err := listNumberedFiles(sstDir, ".sst")
	if err != nil {
		return nil, 0, err
	}

	sstables := make([]*sstable.SSTable, 0, len(files))
	var maxSeq uint64
	for _, f := range files {
		sst, err := sstable.Open(f.path)
		if err != nil {
			for _, opened := range sstables {
				_ = opened.Close()
			}
			return nil, 0, err
		}
		sstMax, err := sst.MaxSeq()
		if err != nil {
			_ = sst.Close()
			for _, opened := range sstables {
				_ = opened.Close()
			}
			return nil, 0, err
		}
		if sstMax > maxSeq {
			maxSeq = sstMax
		}
		sstables = append(sstables, sst)
	}
	return sstables, maxSeq, nil
}

func recoverWALs(walDir string, syncOnWrite bool, mem *memtable.MemTable) (*wal.WAL, int, uint64, error) {
	files, err := listNumberedFiles(walDir, ".wal")
	if err != nil {
		return nil, 0, 0, err
	}
	if len(files) == 0 {
		w, err := wal.Open(walFilePath(walDir, 1), syncOnWrite)
		if err != nil {
			return nil, 0, 0, err
		}
		return w, 1, 0, nil
	}

	var (
		activeWAL *wal.WAL
		activeID  int
		maxSeq    uint64
	)
	for i, f := range files {
		w, err := wal.Open(f.path, syncOnWrite)
		if err != nil {
			return nil, 0, 0, err
		}
		recs, err := w.Recover()
		if err != nil {
			_ = w.Close()
			return nil, 0, 0, err
		}
		for _, rec := range recs {
			if rec.Seq > maxSeq {
				maxSeq = rec.Seq
			}
			if rec.Type == wal.OpDelete {
				mem.Delete(string(rec.Key), rec.Seq)
			} else {
				mem.Put(string(rec.Key), rec.Value, rec.Seq)
			}
		}
		if i == len(files)-1 {
			activeWAL = w
			activeID = f.id
		} else {
			_ = w.Close()
		}
	}
	return activeWAL, activeID, maxSeq, nil
}

type numberedFile struct {
	id   int
	path string
}

func listNumberedFiles(dir, suffix string) ([]numberedFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read dir %q: %w", dir, err)
	}

	var files []numberedFile
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != suffix {
			continue
		}
		id, err := strconv.Atoi(strings.TrimSuffix(entry.Name(), suffix))
		if err != nil {
			return nil, fmt.Errorf("parse filename %q: %w", entry.Name(), err)
		}
		files = append(files, numberedFile{
			id:   id,
			path: filepath.Join(dir, entry.Name()),
		})
	}
	slices.SortFunc(files, func(a, b numberedFile) int {
		return a.id - b.id
	})
	return files, nil
}

func walFilePath(walDir string, id int) string {
	return filepath.Join(walDir, fmt.Sprintf("%06d.wal", id))
}
