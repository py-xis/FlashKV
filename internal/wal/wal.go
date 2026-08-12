// Package wal implements the crash-safe append-only Write-Ahead Log
package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/py-xis/flashdb/internal/coding"
)

type WAL struct {
	mu          sync.Mutex
	file        *os.File
	path        string
	syncOnWrite bool
	offset      int64
}

// Path returns the filesystem path of the WAL file.
func (w *WAL) Path() string {
	return w.path
}

// Offset returns the current byte offset (valid size) of the WAL file.
func (w *WAL) Offset() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.offset
}

// Append encodes rec and appends it to the log, returning the starting byte
// offset of the written frame.
func (w *WAL) Append(rec Record) (int64, error) {
	frame, err := encodeRecord(rec)
	if err != nil {
		return 0, err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return 0, ErrClosed
	}

	startOffset := w.offset
	n, err := w.file.Write(frame)
	if err != nil {
		return 0, fmt.Errorf("wal write: %w", err)
	}
	w.offset += int64(n)

	if w.syncOnWrite {
		if err := w.file.Sync(); err != nil {
			return 0, fmt.Errorf("wal sync: %w", err)
		}
	}

	return startOffset, nil
}

// Recover scans the WAL from the start, verifies each frame's CRC32-C
// checksum, truncates any torn or corrupted tail bytes back to the last valid
// frame boundary, and positions the file for subsequent appends.
func (w *WAL) Recover() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil, ErrClosed
	}

	info, err := w.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("wal stat: %w", err)
	}
	fileSize := info.Size()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("wal seek start: %w", err)
	}

	var (
		records         []Record
		hdrBuf          [frameHeaderSize]byte
		crc             = coding.NewCRC32()
		lastValidOffset int64
		needsTruncate   bool
	)

	for {
		_, err := io.ReadFull(w.file, hdrBuf[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			needsTruncate = true
			break
		}
		if err != nil {
			return nil, fmt.Errorf("wal read header at %d: %w", lastValidOffset, err)
		}

		hdr := decodeHeader(hdrBuf[:])
		if !hdr.opType.Valid() {
			needsTruncate = true
			break
		}

		payloadLen := int64(hdr.keyLen) + int64(hdr.valLen)
		if payloadLen < 0 || lastValidOffset+frameHeaderSize+payloadLen > fileSize {
			needsTruncate = true
			break
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(w.file, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				needsTruncate = true
				break
			}
			return nil, fmt.Errorf("wal read payload at %d: %w", lastValidOffset, err)
		}

		crc.Reset()
		_, _ = crc.Write(hdrBuf[4:])
		_, _ = crc.Write(payload)
		if crc.Sum32() != hdr.crc {
			needsTruncate = true
			break
		}

		var val []byte
		if hdr.valLen > 0 {
			val = payload[hdr.keyLen:]
		}

		records = append(records, Record{
			Seq:   hdr.seq,
			Type:  hdr.opType,
			Key:   payload[:hdr.keyLen:hdr.keyLen],
			Value: val,
		})
		lastValidOffset += frameHeaderSize + payloadLen
	}

	if needsTruncate {
		if err := w.file.Truncate(lastValidOffset); err != nil {
			return nil, fmt.Errorf("wal truncate to %d: %w", lastValidOffset, err)
		}
		if err := w.file.Sync(); err != nil {
			return nil, fmt.Errorf("wal sync after truncate: %w", err)
		}
	}

	if _, err := w.file.Seek(lastValidOffset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("wal seek to %d: %w", lastValidOffset, err)
	}
	w.offset = lastValidOffset

	return records, nil
}

// Recover opens the WAL at path, returns all valid records while truncating any
// torn or corrupted tail, and closes the file.
func Recover(path string) ([]Record, error) {
	w, err := Open(path, false)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = w.Close()
	}()

	return w.Recover()
}