package interfaces

import (
	"context"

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
	GetBalances(clientIDs []int64) (map[int64]int64, error)
	GetBalance(clientID int64) (int64, error)
	GetDBState() (map[int64]int64, error)
	AcquireLocks(req *bankpb.TransactionRequest) bool
	ReleaseLocks(req *bankpb.TransactionRequest)
	ExecuteRouter(ctx context.Context)
	Reset(InitBalance int64)
}

// ConfigInterface is the interface for the config
type ConfigInterface interface {
	SetAlive(alive bool)
	GetAlive() bool
}
