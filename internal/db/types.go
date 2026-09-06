package db

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/py-xis/flashdb/internal/memtable"
	"github.com/py-xis/flashdb/internal/sstable"
	"github.com/py-xis/flashdb/internal/wal"
)

const (
	defaultFlushThresholdBytes uint64 = 4 << 20 // 4 MB
	defaultWatchBufferSize            = 256
)

var ErrClosed = errors.New("db: closed")

type Config struct {
	FlushThresholdBytes uint64
	SyncOnWrite         bool
	WatchBufferSize     int
	SparseIndexInterval int
}

type WatchEvent struct {
	Key   string
	Value []byte
	Seq   uint64
	Type  wal.OpType
}

type watcher struct {
	prefix string
	ch     chan WatchEvent
}

type DB struct {
	mu             sync.RWMutex
	dir            string
	walDir         string
	sstDir         string
	flushThreshold      uint64
	syncOnWrite         bool
	watchBufSize        int
	sparseIndexInterval int

	seq      atomic.Uint64
	wal      *wal.WAL
	walID    int
	mem      *memtable.MemTable
	sstables []*sstable.SSTable
	closed   bool
	done     chan struct{}

	watchMu     sync.Mutex
	nextWatchID uint64
	watchers    map[uint64]*watcher
}
