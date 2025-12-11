package statelog

import (
	"log"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// logRecord is a struct that contains the log record for a transaction
type logRecord struct {
	b              *cpb.BallotNumber
	sequenceNum    int64
	request        *bankpb.TransactionRequest
	accepted       bool
	committed      bool
	executed       bool
	phase          paxospb.PhaseType
	otherLogRecord *otherLogRecord // log record for the other phase
}

type otherLogRecord struct {
	accepted  bool
	committed bool
	executed  bool
	phase     paxospb.PhaseType
}

// statusString returns the status string for a given log record
func statusString[T logRecord | otherLogRecord](record *T) string {
	if record == nil {
		return "X"
	}
	switch record := any(record).(type) {
	case *logRecord:
		if record.executed {
			return "E"
		}
		if record.committed {
			return "C"
		}
		if record.accepted {
			return "A"
		}
	case *otherLogRecord:
		if record.executed {
			return "E"
		}
		if record.committed {
			return "C"
		}
		if record.accepted {
			return "A"
		}
	default:
		log.Panicf("[statusString] Unknown record type: %T", record)
		return "X"
	}
	return "X"
}

func createOtherLogRecord(phase paxospb.PhaseType) *otherLogRecord {
	return &otherLogRecord{
		accepted:  false,
		committed: false,
		executed:  false,
		phase:     phase,
	}
}

// CreateLogRecord creates a new log record
func createLogRecord(ballotNumber *cpb.BallotNumber, sequenceNumber int64, request *bankpb.TransactionRequest, phase paxospb.PhaseType) *logRecord {
	return &logRecord{
		b:              ballotNumber,
		sequenceNum:    sequenceNumber,
		request:        request,
		accepted:       false,
		committed:      false,
		executed:       false,
		phase:          phase,
		otherLogRecord: nil,
	}
}
