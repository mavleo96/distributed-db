package executor

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/crypto"
)

// checkpointStore is a struct that contains the checkpoint store
type checkpointStore struct {
	mutex         sync.RWMutex
	checkpointMap map[int64]*CheckpointObject
}

// CheckpointObject is a struct that contains the checkpoint object
type CheckpointObject struct {
	SequenceNum int64
	Digest      []byte
	Snapshot    map[int64]int64
}

// addCheckpoint adds a checkpoint for a given sequence number
func (c *checkpointStore) addCheckpoint(sequenceNum int64, snapshot map[int64]int64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	digest := crypto.DigestAny(snapshot)
	c.checkpointMap[sequenceNum] = &CheckpointObject{
		SequenceNum: sequenceNum,
		Digest:      digest,
		Snapshot:    snapshot,
	}
}

// getCheckpoint gets the checkpoint for a given sequence number
func (c *checkpointStore) getCheckpoint(sequenceNum int64) *CheckpointObject {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.checkpointMap[sequenceNum]
}

// purgeCheckpointBelow purges the checkpoint below a given sequence number
func (c *checkpointStore) purgeCheckpointBelow(sequenceNum int64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for i := range c.checkpointMap {
		if i < sequenceNum {
			delete(c.checkpointMap, i)
		}
	}
}

// reset resets the checkpoint store
func (c *checkpointStore) reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.checkpointMap = make(map[int64]*CheckpointObject, 10)
}

// createCheckpointStore creates a new checkpoint store
func createCheckpointStore() *checkpointStore {
	return &checkpointStore{
		mutex:         sync.RWMutex{},
		checkpointMap: make(map[int64]*CheckpointObject, 10),
	}
}
