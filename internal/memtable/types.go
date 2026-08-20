// contains the types that will be used in the memtable
package memtable

import (
	"sync"

	"github.com/py-xis/flashdb/internal/wal"
)

type ValueVersion struct {
	Seq   uint64
	Value []byte
	Type  wal.OpType
}

// Entry holds a key and a snapshot of its versions for SSTable flushing.
type Entry struct {
	Key      string
	Versions []ValueVersion
}

type MemTable struct {
	data map[string][]ValueVersion
	size uint64
	mu   sync.RWMutex
}
