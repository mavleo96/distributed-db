package statelog

import (
	"fmt"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	"google.golang.org/protobuf/proto"
)

// StateLog is a struct that contains the state of the paxos system
type StateLog struct {
	mutex                       sync.RWMutex
	lastCheckpointedSequenceNum int64
	id                          string
	log                         map[int64]*logRecord // seq -> record
}

// GetSequenceNumber returns the sequence number for a given request
func (s *StateLog) GetSequenceNumber(request *bankpb.TransactionRequest) int64 {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	for _, record := range s.log {
		if record != nil && proto.Equal(record.request, request) {
			return record.sequenceNum
		}
	}
	return 0
}

// AssignSequenceNumberAndCreateRecord assigns a sequence number to a log record for a given digest and creates a new log record if not found
// func (s *StateLog) AssignSequenceNumberAndCreateRecord(ballotNumber *pb.BallotNumber, request *bankpb.TransactionRequest, phase paxospb.PhaseType) int64 {
func (s *StateLog) AssignSequenceNumberAndCreateRecord(ballotNumber *cpb.BallotNumber, request *bankpb.TransactionRequest) int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Check if request is already in log record
	for sequenceNum := range s.log {
		record, exists := s.log[sequenceNum]
		if !exists {
			continue
		}
		if record != nil && proto.Equal(record.request, request) {
			if utils.CompareBallotNumbers(ballotNumber, record.b) == 1 {
				record.b = ballotNumber
				return record.sequenceNum
			}
			return record.sequenceNum
		}
	}

	// If request is not in log record, assign new sequence number
	sequenceNum := s.lastCheckpointedSequenceNum + 1
	if utils.Max(utils.Keys(s.log)) != 0 {
		sequenceNum = utils.Max(utils.Keys(s.log)) + 1
	}
	// s.log[sequenceNum] = createLogRecord(ballotNumber, sequenceNum, request, phase)
	s.log[sequenceNum] = createLogRecord(ballotNumber, sequenceNum, request)

	return sequenceNum
}

// CreateRecordIfNotExists creates a new log record if not found
// func (s *StateLog) CreateRecordIfNotExists(ballotNumber *pb.BallotNumber, sequenceNum int64, request *bankpb.TransactionRequest, phase paxospb.PhaseType) {
func (s *StateLog) CreateRecordIfNotExists(ballotNumber *cpb.BallotNumber, sequenceNum int64, request *bankpb.TransactionRequest) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, exists := s.log[sequenceNum]; !exists {
		// s.log[sequenceNum] = createLogRecord(ballotNumber, sequenceNum, request, phase)
		s.log[sequenceNum] = createLogRecord(ballotNumber, sequenceNum, request)
	}
	// if ballotNumberIsHigher(s.log[sequenceNum].b, ballotNumber) {
	if utils.CompareBallotNumbers(ballotNumber, s.log[sequenceNum].b) == 1 {
		s.log[sequenceNum].b = ballotNumber
		s.log[sequenceNum].request = request
	}
}

// Exists returns true if the log record exists for a given sequence number
func (s *StateLog) Exists(sequenceNum int64) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	_, exists := s.log[sequenceNum]
	return exists
}

// Delete deletes the log record for a given sequence number
func (s *StateLog) Delete(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.log, sequenceNum)
}

// MaxSequenceNum returns the maximum sequence number in the log
func (s *StateLog) MaxSequenceNum() int64 {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	if utils.Max(utils.Keys(s.log)) == 0 {
		return s.lastCheckpointedSequenceNum
	}
	return utils.Max(utils.Keys(s.log))
}

// GetBallotNumber returns the ballot number for a given sequence number
func (s *StateLog) GetBallotNumber(sequenceNum int64) *cpb.BallotNumber {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return nil
	}
	return record.b
}

// GetRequest returns the request for a given sequence number
func (s *StateLog) GetRequest(sequenceNum int64) *bankpb.TransactionRequest {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return nil
	}
	return record.request
}

// SetRequest sets the request for a given sequence number
func (s *StateLog) SetRequest(sequenceNum int64, request *bankpb.TransactionRequest) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return
	}
	record.request = request
}

// // GetPhase returns the phase for a given sequence number
// func (s *StateLog) GetPhase(sequenceNum int64) paxospb.PhaseType {
// 	s.mutex.RLock()
// 	defer s.mutex.RUnlock()
// 	record, exists := s.log[sequenceNum]
// 	if !exists {
// 		// TODO: possible bug here sequence number is not assigned yet
// 		return paxospb.PhaseType_PHASE_NULL
// 	}
// 	return record.phase
// }

// IsAccepted returns true if the transaction is accepted
func (s *StateLog) IsAccepted(sequenceNum int64) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return false
	}
	return record.accepted
}

// IsCommitted returns true if the transaction is committed
func (s *StateLog) IsCommitted(sequenceNum int64) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return false
	}
	return record.committed
}

// IsExecuted returns true if the transaction is executed
func (s *StateLog) IsExecuted(sequenceNum int64) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return false
	}
	return record.executed
}

// SetAccepted sets the accepted flag for a transaction
func (s *StateLog) SetAccepted(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return
	}
	record.accepted = true
}

// SetCommitted sets the committed flag for a transaction
func (s *StateLog) SetCommitted(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return
	}
	record.committed = true
	record.accepted = true
}

// SetExecuted sets the executed flag for a transaction
func (s *StateLog) SetExecuted(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return
	}
	record.executed = true
}

// GetPendingCount returns the number of pending transactions
func (s *StateLog) GetPendingCount() int64 {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	pendingCount := int64(0)
	for _, record := range s.log {
		if !record.executed {
			pendingCount++
		}
	}
	return pendingCount
}

// GetLastCheckpointedSequenceNum returns the last checkpointed sequence number
func (s *StateLog) GetLastCheckpointedSequenceNum() int64 {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.lastCheckpointedSequenceNum
}

// UpdateLastCheckpointedSequenceNum updates the last checkpointed sequence number if higher
func (s *StateLog) UpdateLastCheckpointedSequenceNum(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if sequenceNum > s.lastCheckpointedSequenceNum {
		s.lastCheckpointedSequenceNum = sequenceNum
	}
}

// GetAcceptedLog returns the accepted log
func (s *StateLog) GetAcceptedLog() []*paxospb.AcceptedMessage {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	acceptedLog := make([]*paxospb.AcceptedMessage, 0)
	for _, record := range s.log {
		acceptedLog = append(acceptedLog, &paxospb.AcceptedMessage{
			B:           record.b,
			SequenceNum: record.sequenceNum,
			Message:     record.request,
			NodeID:      s.id,
		})
	}
	return acceptedLog
}

// PurgeBelow purges the log below a given sequence number
func (s *StateLog) PurgeBelowOrEqual(sequenceNum int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for i := range s.log {
		if i <= sequenceNum {
			delete(s.log, i)
		}
	}
}

// GetLogString returns the log string for a given sequence number
func (s *StateLog) GetLogString(sequenceNum int64) string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	record, exists := s.log[sequenceNum]
	if !exists {
		return fmt.Sprintf("s: %d, status: X", sequenceNum)
	}
	status := statusString(record)
	return fmt.Sprintf("s: %d, status: %s, ballot number: %s, request: %s", sequenceNum, status, utils.LoggingString(record.b), utils.LoggingString(record.request))
}

// Reset resets the state log
func (s *StateLog) Reset() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.log = make(map[int64]*logRecord, 100)
}

// CreateStateLog creates a new state log
func CreateStateLog(id string) *StateLog {
	return &StateLog{
		id:    id,
		mutex: sync.RWMutex{},
		log:   make(map[int64]*logRecord, 100),
	}
}
