package executor

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/crypto"
)

// CheckpointStore is a struct that contains the checkpoint store
type CheckpointStore struct {
	mutex         sync.RWMutex
	checkpointMap map[int64]*CheckpointObject
}

// CheckpointObject is a struct that contains the checkpoint object
type CheckpointObject struct {
	SequenceNum int64
	Digest      []byte
	Snapshot    map[int64]int64
}

// AddCheckpoint adds a checkpoint for a given sequence number
func (c *CheckpointStore) AddCheckpoint(sequenceNum int64, snapshot map[int64]int64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	digest := crypto.DigestAny(snapshot)
	c.checkpointMap[sequenceNum] = &CheckpointObject{
		SequenceNum: sequenceNum,
		Digest:      digest,
		Snapshot:    snapshot,
	}
}

// GetCheckpoint gets the checkpoint for a given sequence number
func (c *CheckpointStore) GetCheckpoint(sequenceNum int64) *CheckpointObject {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.checkpointMap[sequenceNum]
}

// PurgeCheckpointBelow purges the checkpoint below a given sequence number
func (c *CheckpointStore) PurgeCheckpointBelow(sequenceNum int64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for i := range c.checkpointMap {
		if i < sequenceNum {
			delete(c.checkpointMap, i)
		}
	}
}

// Reset resets the checkpoint store
func (c *CheckpointStore) Reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.checkpointMap = make(map[int64]*CheckpointObject, 10)
}

// CreateCheckpointStore creates a new checkpoint store
func CreateCheckpointStore() *CheckpointStore {
	return &CheckpointStore{
		mutex:         sync.RWMutex{},
		checkpointMap: make(map[int64]*CheckpointObject, 10),
	}
}
