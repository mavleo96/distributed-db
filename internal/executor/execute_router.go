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

			// If request is below checkpointed sequence number, respond with -1000
			if executeRequest.SequenceNum <= e.stateLog.GetLastCheckpointedSequenceNum() {
				executeRequest.ResultCh <- -1000
				log.Infof("[Executor] Responding with -1000 for sequence number %d because it is below checkpointed sequence number", executeRequest.SequenceNum)
				close(executeRequest.ResultCh)
				continue executeLoop
			}

			// If request is below last executed sequence number and not in prepared only sequence number, respond with -1000
			if executeRequest.SequenceNum <= e.GetLastExecutedSequenceNum() && !e.preparedOnlySequenceNum.Contains(executeRequest.SequenceNum) {
				executeRequest.ResultCh <- -1000
				log.Infof("[Executor] Responding with -1000 for sequence number %d because it is below last executed sequence number and not in prepared only sequence number", executeRequest.SequenceNum)
				close(executeRequest.ResultCh)
				continue executeLoop
			}

			// Enqueue execute request
			e.enqueue(executeRequest.SequenceNum, executeRequest)

			// TODO: need to handle commit / aborts for prepared only sequence numbers

			// Try to clear the queue as much as possible
			lastExecutedSequenceNum := e.GetLastExecutedSequenceNum()
		tryLoop:
			for i := lastExecutedSequenceNum + 1; ; i++ {
				// for i := startSequenceNum; i <= maxSequenceNum; i++ {
				// if !e.stateLog.IsCommitted(i) {
				// 	log.Infof("[Executor] Sequence number %d is not committed", i)
				// 	continue executeLoop
				// }

				// Check if in queue
				executeRequests := e.dequeue(i)
				log.Infof("[Executor] Dequeued %d execute requests for sequence number %d", len(executeRequests), i)
				if len(executeRequests) == 0 {
					log.Infof("[Executor] No execute requests found for sequence number %d; not committed maybe", i)
					break tryLoop
				}

				// Loop through execute requests and find phase type
				// null < prepare < abort || commit
				phase := paxospb.PhaseType_PHASE_NULL
				for _, executeRequest := range executeRequests {
					if phase == paxospb.PhaseType_PHASE_NULL {
						phase = executeRequest.Phase
					} else if phase == paxospb.PhaseType_PHASE_PREPARE &&
						(executeRequest.Phase == paxospb.PhaseType_PHASE_ABORT || executeRequest.Phase == paxospb.PhaseType_PHASE_COMMIT) {
						phase = executeRequest.Phase
					}
					// debug assert can't go to abort from commit or commit from abort
					if phase == paxospb.PhaseType_PHASE_ABORT && executeRequest.Phase == paxospb.PhaseType_PHASE_COMMIT {
						log.Fatalf("[Executor] Can't go to abort from commit for sequence number %d", i)
						continue tryLoop
					}
					if phase == paxospb.PhaseType_PHASE_COMMIT && executeRequest.Phase == paxospb.PhaseType_PHASE_ABORT {
						log.Fatalf("[Executor] Can't go to commit from abort for sequence number %d", i)
						continue tryLoop
					}
				}

				// Check if already executed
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
					p := map[int64]paxospb.PhaseType{i: phase}
					results, err := e.db.UpdateTransaction(s, r, a, p)
					if err != nil {
						log.Warn(err)
					}
					success = results[i]
					if phase != paxospb.PhaseType_PHASE_PREPARE {
						e.db.ReleaseLocks(request)
					} else {
						log.Infof("[Executor] adding to prepared only sequence number", i)
						e.addPreparedOnlySequenceNum(i)
					}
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
