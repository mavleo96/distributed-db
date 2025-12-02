package executor

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// Executor represents the executor for the Paxos server
type Executor struct {
	mutex                   sync.RWMutex
	stateLog                *statelog.StateLog
	dedupTable              *statelog.DedupTable
	executeQueue            map[int64][]ExecuteRequest // sequence number -> execute requests
	lastExecutedSequenceNum int64
	k                       int64

	// Components
	checkpointStore *CheckpointStore

	// Database
	db *database.Database

	// Channels
	executionTriggerCh  chan ExecuteRequest
	installCheckpointCh chan CheckpointInstallRequest
}

// ExecuteRequest is a request to execute a transaction
type ExecuteRequest struct {
	SequenceNum int64
	ResultCh    chan<- int64
}

// CheckpointInstallRequest is a request to install a checkpoint
type CheckpointInstallRequest struct {
	SequenceNum int64
	SignalCh    chan<- struct{}
}

// Enqueue is used to enqueue an execute request
func (e *Executor) enqueue(sequenceNum int64, executeRequest ExecuteRequest) {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	// Create queue if not exists
	if _, ok := e.executeQueue[sequenceNum]; !ok {
		e.executeQueue[sequenceNum] = make([]ExecuteRequest, 0)
	}
	e.executeQueue[sequenceNum] = append(e.executeQueue[sequenceNum], executeRequest)
}

// Dequeue is used to dequeue execute requests for a given sequence number
func (e *Executor) dequeue(sequenceNum int64) []ExecuteRequest {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	executeRequests := e.executeQueue[sequenceNum]
	delete(e.executeQueue, sequenceNum)
	return executeRequests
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

// GetDBState returns the database state
func (e *Executor) GetDBState() (map[int64]int64, error) {
	return e.db.GetDBState()
}

// AddCheckpoint adds a checkpoint for a given sequence number
func (e *Executor) AddCheckpoint(sequenceNum int64, snapshot map[int64]int64) {
	e.checkpointStore.AddCheckpoint(sequenceNum, snapshot)
}

// GetCheckpoint gets the checkpoint for a given sequence number
func (e *Executor) GetCheckpoint(sequenceNum int64) *CheckpointObject {
	return e.checkpointStore.GetCheckpoint(sequenceNum)
}

// PurgeCheckpointBelow purges the checkpoint below a given sequence number
func (e *Executor) PurgeCheckpointBelow(sequenceNum int64) {
	e.checkpointStore.PurgeCheckpointBelow(sequenceNum)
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
	e.checkpointStore.Reset()
	e.db.ResetDB(InitBalance)
	e.executeQueue = make(map[int64][]ExecuteRequest)
	e.lastExecutedSequenceNum = 0
}

// CreateExecutor is used to create a new executor
func CreateExecutor(stateLog *statelog.StateLog, dedupTable *statelog.DedupTable, k int64, db *database.Database) *Executor {
	checkpointStore := CreateCheckpointStore()
	return &Executor{
		mutex:               sync.RWMutex{},
		stateLog:            stateLog,
		dedupTable:          dedupTable,
		executeQueue:        make(map[int64][]ExecuteRequest),
		k:                   k,
		checkpointStore:     checkpointStore,
		db:                  db,
		executionTriggerCh:  make(chan ExecuteRequest, 100),
		installCheckpointCh: make(chan CheckpointInstallRequest, 100),
	}
}
