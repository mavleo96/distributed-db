package statelog

import (
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
)

// logRecord is a struct that contains the log record for a transaction
type logRecord struct {
	b           *cpb.BallotNumber
	sequenceNum int64
	request     *bankpb.TransactionRequest
	accepted    bool
	committed   bool
	executed    bool
	// phase       paxospb.PhaseType
}

// statusString returns the status string for a given log record
func statusString(record *logRecord) string {
	if record == nil {
		return "X"
	}
	if record.executed {
		return "E"
	}
	if record.committed {
		return "C"
	}
	if record.accepted {
		return "A"
	}
	return "X"
}

// CreateLogRecord creates a new log record
// func createLogRecord(ballotNumber *pb.BallotNumber, sequenceNumber int64, request *bankpb.TransactionRequest, phase paxospb.PhaseType) *logRecord {
func createLogRecord(ballotNumber *cpb.BallotNumber, sequenceNumber int64, request *bankpb.TransactionRequest) *logRecord {
	return &logRecord{
		b:           ballotNumber,
		sequenceNum: sequenceNumber,
		request:     request,
		accepted:    false,
		committed:   false,
		executed:    false,
		// phase:       phase,
	}
}
