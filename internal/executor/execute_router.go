package executor

import (
	"context"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// ExecuteRouter is the main routine for the executor
func (e *Executor) ExecuteRouter(ctx context.Context) {
executeLoop:
	for {
		select {
		case <-ctx.Done():
			return
		case executeRequest := <-e.executionTriggerCh:
			log.Infof("[Executor] Received execute request for sequence number %d", executeRequest.SequenceNum)

			// Enqueue execute request
			e.enqueue(executeRequest.SequenceNum, executeRequest)

			// If request is already executed, send signal to requestor
			if executeRequest.SequenceNum <= e.stateLog.GetLastCheckpointedSequenceNum() ||
				e.stateLog.IsExecuted(executeRequest.SequenceNum) {
				// TODO: this is a debug value to check for race condition
				executeRequest.ResultCh <- -1000
				close(executeRequest.ResultCh)
				continue executeLoop
			}

			// Try to execute the transaction
			lastExecutedSequenceNum := e.GetLastExecutedSequenceNum()
			maxSequenceNum := e.stateLog.MaxSequenceNum()
		tryLoop:
			for i := lastExecutedSequenceNum + 1; i <= maxSequenceNum; i++ {
				if !e.stateLog.IsCommitted(i) {
					log.Infof("[Executor] Sequence number %d is not committed", i)
					continue executeLoop
				}
				if e.stateLog.IsExecuted(i) {
					log.Fatalf("[Executor] Sequence number %d was executed but state maxexecuted sequence number is %d", i, e.GetLastExecutedSequenceNum())
					continue tryLoop
				}

				// Execute transaction
				request := e.stateLog.GetRequest(i)
				var result int64
				// var err error
				switch request.Transaction.Type {
				case bankpb.Type_TYPE_SEND:
					var success bool
					t := request.Transaction
					// TODO: need to pass phase correctly and release locks correctly
					s := map[int64]int64{i: t.Sender}
					r := map[int64]int64{i: t.Receiver}
					a := map[int64]int64{i: t.Amount}
					p := map[int64]paxospb.PhaseType{i: paxospb.PhaseType_PHASE_PREPARE}
					results, err := e.db.UpdateTransaction(s, r, a, p)
					if err != nil {
						log.Warn(err)
					}
					success = results[i]
					e.db.ReleaseLocks(request)
					result = utils.BoolToInt64(success)
				case bankpb.Type_TYPE_NOOP:
					log.Warnf("[Executor] Sequence number %d is noop", i)
					result = 0
				default:
					log.Fatalf("[Executor] Unknown transaction type: %s", request.Transaction.Type)
					result = -1
				}

				// Add to executed log
				e.stateLog.SetExecuted(i)
				// e.dedupTable.UpdateLastResult(request.Sender, request.Timestamp, result)
				e.dedupTable.AddResult(i, request.Sender, request.Timestamp, result)
				log.Infof("[Executor] Executed sequence number %d, %s", i, utils.LoggingString(request))

				e.SetLastExecutedSequenceNum(i)

				// Create checkpoint and save to checkpoint manager
				if i%e.k == 0 {
					dbState, err := e.db.GetDBState()
					if err != nil {
						log.Warn(err)
					}
					log.Infof("[Executor] Creating checkpoint for sequence number %d", i)
					e.checkpointStore.addCheckpoint(i, dbState)
				}

				// Dequeue execute requests
				log.Infof("[Executor] Dequeuing execute requests and sending signals for sequence number %d", i)
				executeRequests := e.dequeue(i)
				for _, executeRequest := range executeRequests {
					executeRequest.ResultCh <- result
					close(executeRequest.ResultCh)
				}
			}

		case checkpointInstallRequest := <-e.installCheckpointCh:
			// Get checkpoint
			checkpoint := e.checkpointStore.getCheckpoint(checkpointInstallRequest.SequenceNum)
			if checkpoint == nil {
				log.Fatalf("[Executor] Checkpoint for sequence number %d is not available", checkpointInstallRequest.SequenceNum)
				continue executeLoop
			}

			// If executed sequence number is greater than or equal to checkpoint sequence number, skip
			if checkpointInstallRequest.SequenceNum <= e.GetLastExecutedSequenceNum() {
				log.Infof("[Executor] Checkpoint for sequence number %d is already installed", checkpointInstallRequest.SequenceNum)

				// Send signal to requestor
				checkpointInstallRequest.SignalCh <- struct{}{}
				close(checkpointInstallRequest.SignalCh)

				continue executeLoop
			}

			// Install checkpoint
			snapshot := checkpoint.Snapshot
			err := e.db.SetBalances(snapshot)
			if err != nil {
				log.Fatalf("[Executor] Failed to set balances: %v", err)
			}
			e.db.ReleaseAllLocks()
			// TODO: need to clear write ahead log
			log.Infof("[Executor] Installed checkpoint for sequence number %d", checkpointInstallRequest.SequenceNum)

			// Update state
			e.SetLastExecutedSequenceNum(checkpointInstallRequest.SequenceNum)

			// Send signal to requestor
			checkpointInstallRequest.SignalCh <- struct{}{}
			close(checkpointInstallRequest.SignalCh)
		}
	}
}
