package paxos

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
	"github.com/mavleo96/2pc-mavleo96/internal/logger"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// CheckpointManager is responsible for managing check point messages
type CheckpointManager struct {
	mutex    sync.RWMutex
	id       string
	stateLog *statelog.StateLog
	config   *PaxosConfig

	// Component
	executor interfaces.ExecutorInterface
	logger   *logger.Logger

	// checkpoints
	checkpointMessageLog map[int64]*paxospb.CheckpointMessage

	// Function pointers
	sendGetCheckpointRequest func(sequenceNum int64) (*paxospb.Checkpoint, error)
}

// AddCheckpointMessage adds a checkpoint message for a given sequence number
func (c *CheckpointManager) AddCheckpointMessage(sequenceNum int64, checkpointMessage *paxospb.CheckpointMessage) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.checkpointMessageLog[sequenceNum] = checkpointMessage
}

// GetCheckpointMessage gets a checkpoint message for a given sequence number
func (c *CheckpointManager) GetCheckpointMessage(sequenceNum int64) *paxospb.CheckpointMessage {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.checkpointMessageLog[sequenceNum]
}

// PurgeCheckpointMessageBelow purges the checkpoint message below a given sequence number
func (c *CheckpointManager) PurgeCheckpointMessageBelow(sequenceNum int64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for i := range c.checkpointMessageLog {
		if i < sequenceNum {
			delete(c.checkpointMessageLog, i)
		}
	}
}

// Reset resets the checkpoint manager
func (c *CheckpointManager) Reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.checkpointMessageLog = make(map[int64]*paxospb.CheckpointMessage, 5)
}

// CreateCheckpointManager creates a new check point manager
func CreateCheckpointManager(id string, stateLog *statelog.StateLog, config *PaxosConfig, executor interfaces.ExecutorInterface, logger *logger.Logger) *CheckpointManager {
	return &CheckpointManager{
		mutex:                sync.RWMutex{},
		id:                   id,
		stateLog:             stateLog,
		config:               config,
		executor:             executor,
		logger:               logger,
		checkpointMessageLog: make(map[int64]*paxospb.CheckpointMessage, 5),
	}
}
