// Package sstable implements immutable SSTable writers and readers backed by
// an in-memory sparse index and concurrent ReadAt lookups.
//
// File layout:
//
//	[ Data Block: sorted (Key, Seq, Type, Val) records ]
//	[ Sparse Index Block: every Nth key -> file byte offset ]
//	[ Footer (16B): IndexOffset (8B) | MagicNumber (8B) ]
package sstable

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/py-xis/flashdb/internal/coding"
	"github.com/py-xis/flashdb/internal/memtable"
)

func ensureSSTableDir(sstableDir string) error {
	info, err := os.Stat(sstableDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if mkErr := os.MkdirAll(sstableDir, 0o755); mkErr != nil {
				return fmt.Errorf("create sstable dir %q: %w", sstableDir, mkErr)
			}
			return nil
		}
		return fmt.Errorf("stat sstable dir %q: %w", sstableDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("expected sstable dir path %q to be a directory", sstableDir)
	}
	return nil
}

func getLLexSSTableFilePath(sstableDir string) (string, error) {
	if err := ensureSSTableDir(sstableDir); err != nil {
		return "", err
	}

	entries, err := os.ReadDir(sstableDir)
	if err != nil {
		return "", fmt.Errorf("read sstable dir %q: %w", sstableDir, err)
	}

	maxID := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != sstableFileSuffix {
			continue
		}

		nameOnly := strings.TrimSuffix(entry.Name(), sstableFileSuffix)
		id, err := strconv.Atoi(nameOnly)
		if err != nil {
			return "", fmt.Errorf("parse sstable filename %q: %w", entry.Name(), err)
		}
		if id > maxID {
			maxID = id
		}
	}

	nextFileName := fmt.Sprintf("%06d%s", maxID+1, sstableFileSuffix)
	return filepath.Join(sstableDir, nextFileName), nil
}

func CreateSSTableFile(sstableDir string) (*SSTable, error) {
	if sstableDir == "" {
		sstableDir = sstableDirPath
	}

	fullPath, err := getLLexSSTableFilePath(sstableDir)
	if err != nil {
		return nil, fmt.Errorf("resolve sstable path: %w", err)
	}

	file, err := os.OpenFile(fullPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open new sstable file %q: %w", fullPath, err)
	}

	return &SSTable{
		file: file,
		path: fullPath,
		name: strings.TrimSuffix(filepath.Base(fullPath), sstableFileSuffix),
	}, nil
}

func (s *SSTable) Write(entries []memtable.Entry, sparseIndexInterval int) error {
	if sparseIndexInterval <= 0 {
		sparseIndexInterval = DefaultSparseIndexInterval
	}

	sparseIndex := make([]IndexEntry, 0, len(entries)/sparseIndexInterval+1)
	bufWriter := bufio.NewWriter(s.file)

	var offset uint64
	for i, entry := range entries {
		if i%sparseIndexInterval == 0 {
			sparseIndex = append(sparseIndex, IndexEntry{
				Key:    entry.Key,
				Offset: offset,
			})
		}

		serEntry := entry.Serialize()
		n, err := bufWriter.Write(serEntry)
		if err != nil {
			return fmt.Errorf("write sstable entry %q: %w", entry.Key, err)
		}
		offset += uint64(n)
	}

	indexOffset := offset
	serSparseIndex := SerializeIndexEntrySlice(sparseIndex)
	if _, err := bufWriter.Write(serSparseIndex); err != nil {
		return fmt.Errorf("write sstable sparse index: %w", err)
	}

	var footer [footerSize]byte
	coding.PutUint64(footer[0:8], indexOffset)
	coding.PutUint64(footer[8:16], sstableMagicNumber)
	if _, err := bufWriter.Write(footer[:]); err != nil {
		return fmt.Errorf("write sstable footer: %w", err)
	}

	if err := bufWriter.Flush(); err != nil {
		return fmt.Errorf("flush sstable writer: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("sync sstable file: %w", err)
	}

	s.index = sparseIndex
	s.indexOffset = indexOffset
	return nil
}

// Open loads an existing immutable SSTable and reads only its sparse index into memory.
func Open(path string) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open sstable %q: %w", path, err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat sstable %q: %w", path, err)
	}
	if info.Size() < footerSize {
		_ = f.Close()
		return nil, fmt.Errorf("sstable %q too small (%d bytes)", path, info.Size())
	}

	var footer [footerSize]byte
	footerOff := info.Size() - footerSize
	if _, err := f.ReadAt(footer[:], footerOff); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read sstable footer %q: %w", path, err)
	}

	indexOffset := coding.Uint64(footer[0:8])
	magic := coding.Uint64(footer[8:16])
	if magic != sstableMagicNumber {
		_ = f.Close()
		return nil, fmt.Errorf("invalid sstable magic in %q", path)
	}
	if int64(indexOffset) > footerOff {
		_ = f.Close()
		return nil, fmt.Errorf("corrupt sstable index offset in %q", path)
	}

	indexBuf := make([]byte, footerOff-int64(indexOffset))
	if _, err := f.ReadAt(indexBuf, int64(indexOffset)); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read sstable index %q: %w", path, err)
	}

	index, err := DeserializeIndexEntrySlice(indexBuf)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("decode sstable index %q: %w", path, err)
	}

	return &SSTable{
		file:        f,
		path:        path,
		name:        strings.TrimSuffix(filepath.Base(path), sstableFileSuffix),
		index:       index,
		indexOffset: indexOffset,
	}, nil
}

// GetAt returns the newest version of key with Seq <= targetSeq using concurrent ReadAt.
func (s *SSTable) GetAt(key string, targetSeq uint64) (memtable.ValueVersion, bool, error) {
	if len(s.index) == 0 || key < s.index[0].Key {
		return memtable.ValueVersion{}, false, nil
	}

	idx, found := slices.BinarySearchFunc(s.index, key, func(e IndexEntry, target string) int {
		return cmp.Compare(e.Key, target)
	})
	if !found {
		idx--
	}

	start := s.index[idx].Offset
	end := s.indexOffset
	if idx+1 < len(s.index) {
		end = s.index[idx+1].Offset
	}

	block := make([]byte, end-start)
	if _, err := s.file.ReadAt(block, int64(start)); err != nil {
		return memtable.ValueVersion{}, false, fmt.Errorf("read sstable block %q: %w", s.path, err)
	}

	for pos := 0; pos < len(block); {
		entry, n, err := memtable.DeserializeEntry(block[pos:])
		if err != nil {
			return memtable.ValueVersion{}, false, fmt.Errorf("decode sstable entry %q: %w", s.path, err)
		}
		pos += n

		if entry.Key < key {
			continue
		}
		if entry.Key > key {
			return memtable.ValueVersion{}, false, nil
		}

		for _, v := range entry.Versions {
			if v.Seq <= targetSeq {
				return v, true, nil
			}
		}
		return memtable.ValueVersion{}, false, nil
	}

	return memtable.ValueVersion{}, false, nil
}

// MaxSeq returns the highest sequence number stored in this SSTable.
func (s *SSTable) MaxSeq() (uint64, error) {
	var maxSeq uint64
	for i := range s.index {
		start := s.index[i].Offset
		end := s.indexOffset
		if i+1 < len(s.index) {
			end = s.index[i+1].Offset
		}

		block := make([]byte, end-start)
		if _, err := s.file.ReadAt(block, int64(start)); err != nil {
			return 0, fmt.Errorf("read sstable block %q: %w", s.path, err)
		}
		for pos := 0; pos < len(block); {
			entry, n, err := memtable.DeserializeEntry(block[pos:])
			if err != nil {
				return 0, fmt.Errorf("decode sstable entry %q: %w", s.path, err)
			}
			pos += n
			if len(entry.Versions) > 0 && entry.Versions[0].Seq > maxSeq {
				maxSeq = entry.Versions[0].Seq
			}
		}
	}
	return maxSeq, nil
}

// Path returns the filesystem path of the SSTable file.
func (s *SSTable) Path() string {
	return s.path
}

// Close closes the underlying SSTable file.
func (s *SSTable) Close() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
