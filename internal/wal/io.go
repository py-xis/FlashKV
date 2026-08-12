package wal

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Open opens or creates a WAL file at path, creating any missing parent
// directories, and positions the writer at the end of the file.
func Open(path string, syncOnWrite bool) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("wal mkdir %q: %w", filepath.Dir(path), err)
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal open %q: %w", path, err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("wal stat %q: %w", path, err)
	}

	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("wal seek end %q: %w", path, err)
	}

	return &WAL{
		file:        f,
		path:        path,
		syncOnWrite: syncOnWrite,
		offset:      info.Size(),
	}, nil
}

// Sync flushes buffered OS file state to stable storage.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return ErrClosed
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal sync: %w", err)
	}
	return nil
}

// Close closes the underlying WAL file. Subsequent calls are safe no-ops.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	if err != nil {
		return fmt.Errorf("wal close: %w", err)
	}
	return nil
}