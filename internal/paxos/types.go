package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// ExecutorInterface is the interface for the executor
type ExecutorInterface interface {
	GetCheckpoint(sequenceNum int64) *executor.CheckpointObject
	AddCheckpoint(sequenceNum int64, snapshot map[int64]int64)
	PurgeCheckpointBelow(sequenceNum int64)
	GetLastExecutedSequenceNum() int64
	GetExecutionTriggerChannel() chan<- executor.ExecuteRequest
	GetInstallCheckpointChannel() chan<- executor.CheckpointInstallRequest
	GetDBState() (map[int64]int64, error)
	AcquireLocks(req *bankpb.TransactionRequest) bool
	ReleaseLocks(req *bankpb.TransactionRequest)
	Reset(InitBalance int64)
}
