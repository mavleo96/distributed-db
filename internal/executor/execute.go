package executor

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// Executor represents the executor for the Paxos server
type Executor struct {
	mutex                   sync.RWMutex
	stateLog                *statelog.StateLog
	dedupTable              *statelog.DedupTable
	executeQueue            map[int64][]ExecuteRequest // sequence number -> execute requests
	lastExecutedSequenceNum int64
	preparedOnlySequenceNum utils.Set[int64]
	k                       int64

	// Components
	checkpointStore *checkpointStore

	// Database
	db *database.Database

	// Channels
	executionTriggerCh  chan ExecuteRequest
	installCheckpointCh chan CheckpointInstallRequest
}

// GetExecutionTriggerChannel is used to get the execution trigger channel
func (e *Executor) GetExecutionTriggerChannel() chan<- ExecuteRequest {
	e.mutex.RLock()
	defer e.mutex.RUnlock()
	return e.executionTriggerCh
}

// GetInstallCheckpointChannel is used to get the install checkpoint channel
func (e *Executor) GetInstallCheckpointChannel() chan<- CheckpointInstallRequest {
	e.mutex.RLock()
	defer e.mutex.RUnlock()
	return e.installCheckpointCh
}

// GetLastExecutedSequenceNum returns the last executed sequence number
func (e *Executor) GetLastExecutedSequenceNum() int64 {
	e.mutex.RLock()
	defer e.mutex.RUnlock()
	return e.lastExecutedSequenceNum
}

// SetLastExecutedSequenceNum sets the last executed sequence number
func (e *Executor) SetLastExecutedSequenceNum(sequenceNum int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.lastExecutedSequenceNum = sequenceNum
}

// Methods to expose components

// GetBalance returns the balance for a given client ID
func (e *Executor) GetBalances(clientIDs []int64) (map[int64]int64, error) {
	return e.db.GetBalances(clientIDs)
}

// GetBalance returns the balance for a given client ID
func (e *Executor) GetBalance(clientID int64) (int64, error) {
	balances, err := e.GetBalances([]int64{clientID})
	if err != nil {
		return 0, err
	}
	return balances[clientID], nil
}

// GetDBState returns the database state
func (e *Executor) GetDBState() (map[int64]int64, error) {
	return e.db.GetDBState()
}

// AddCheckpoint adds a checkpoint for a given sequence number
func (e *Executor) AddCheckpoint(sequenceNum int64, snapshot map[int64]int64) {
	e.checkpointStore.addCheckpoint(sequenceNum, snapshot)
}

// GetCheckpoint gets the checkpoint for a given sequence number
func (e *Executor) GetCheckpoint(sequenceNum int64) *CheckpointObject {
	return e.checkpointStore.getCheckpoint(sequenceNum)
}

// PurgeCheckpointBelow purges the checkpoint below a given sequence number
func (e *Executor) PurgeCheckpointBelow(sequenceNum int64) {
	e.checkpointStore.purgeCheckpointBelow(sequenceNum)
}

// AcquireLocks acquires locks for a given request
func (e *Executor) AcquireLocks(req *bankpb.TransactionRequest) bool {
	return e.db.AcquireLocks(req)
}

// ReleaseLocks releases locks for a given request
func (e *Executor) ReleaseLocks(req *bankpb.TransactionRequest) {
	e.db.ReleaseLocks(req)
}

// Builder and Reset methods

// Reset resets the executor
func (e *Executor) Reset(InitBalance int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.checkpointStore.reset()
	e.db.Reset(InitBalance)
	e.executeQueue = make(map[int64][]ExecuteRequest)
	e.lastExecutedSequenceNum = 0
	e.preparedOnlySequenceNum = utils.NewSet[int64]()
}

// CreateExecutor is used to create a new executor
func CreateExecutor(stateLog *statelog.StateLog, dedupTable *statelog.DedupTable, k int64, db *database.Database) *Executor {
	checkpointStore := createCheckpointStore()
	return &Executor{
		mutex:                   sync.RWMutex{},
		stateLog:                stateLog,
		dedupTable:              dedupTable,
		executeQueue:            make(map[int64][]ExecuteRequest),
		preparedOnlySequenceNum: utils.NewSet[int64](),
		k:                       k,
		checkpointStore:         checkpointStore,
		db:                      db,
		executionTriggerCh:      make(chan ExecuteRequest, 100),
		installCheckpointCh:     make(chan CheckpointInstallRequest, 100),
	}
}
