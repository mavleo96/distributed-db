package executor

import paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"

// ExecuteRequest is a request to execute a transaction
type ExecuteRequest struct {
	SequenceNum int64
	ResultCh    chan<- int64
	Phase       paxospb.PhaseType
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

// addPreparedOnlySequenceNum is used to add a sequence number to the prepared only set
func (e *Executor) addPreparedOnlySequenceNum(sequenceNum int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.preparedOnlySequenceNum.Add(sequenceNum)
}

// removePreparedOnlySequenceNum is used to remove a sequence number from the prepared only set
func (e *Executor) removePreparedOnlySequenceNum(sequenceNum int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.preparedOnlySequenceNum.Remove(sequenceNum)
}
