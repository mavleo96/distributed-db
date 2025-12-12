package executor

import (
	"context"
	"slices"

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

			if executeRequest.SequenceNum <= e.GetLastExecutedSequenceNum() && e.preparedOnlySequenceNum.Contains(executeRequest.SequenceNum) {
				log.Infof("[Executor] Sequence number %d is in prepared only sequence number", executeRequest.SequenceNum)
				seq := executeRequest.SequenceNum
				phase := executeRequest.Phase
				if phase != paxospb.PhaseType_PHASE_COMMIT && phase != paxospb.PhaseType_PHASE_ABORT {
					// log.Fatalf("[Executor] Sequence number %d has phase %s but must be commit or abort", seq, phase.String())
					continue executeLoop
				}

				request := e.stateLog.GetRequest(seq)
				t := request.Transaction
				s := map[int64]int64{seq: t.Sender}
				r := map[int64]int64{seq: t.Receiver}
				a := map[int64]int64{seq: t.Amount}
				p := map[int64]paxospb.PhaseType{seq: phase}
				results, err := e.db.UpdateTransaction(s, r, a, p)
				if err != nil {
					log.Warn(err)
				}
				log.Infof("[Executor] Updated transaction for sequence number %d, phase %s, results: %v", seq, phase.String(), results)
				e.db.ReleaseLocks(request)
				e.removePreparedOnlySequenceNum(seq)

				// Set executed in state log and add result to dedup table
				e.stateLog.SetExecuted(seq, phase)
				e.dedupTable.AddResult(seq, request.Sender, request.Timestamp, results[seq])

				result := results[seq]
				executeRequest.ResultCh <- result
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

				phaseSet := utils.NewSet[paxospb.PhaseType]()
				for _, executeRequest := range executeRequests {
					phaseSet.Add(executeRequest.Phase)
				}
				phases := phaseSet.Elements()
				slices.Sort(phases)
				if len(phases) > 1 && phases[0] != paxospb.PhaseType_PHASE_PREPARE {
					log.Fatalf("[Executor] Sequence number %d has phases %v but first phase must be prepare", i, phases)
					continue tryLoop
				}
				phase := utils.LastElement(phases)

				// Check if already executed
				if e.stateLog.IsExecuted(i, phase) {
					log.Fatalf("[Executor] Sequence number %d was executed but state maxexecuted sequence number is %d", i, e.GetLastExecutedSequenceNum())
					continue tryLoop
				}

				// Execute transaction
				request := e.stateLog.GetRequest(i)
				var result int64
				var benchmarkResult any
				var err error
				switch request.Transaction.Type {
				case bankpb.Type_TYPE_SEND:
					t := request.Transaction

					s := map[int64]int64{i: t.Sender}
					r := map[int64]int64{i: t.Receiver}
					a := map[int64]int64{i: t.Amount}
					p := map[int64]paxospb.PhaseType{i: phase}
					results, err := e.db.UpdateTransaction(s, r, a, p)
					if err != nil {
						log.Warn(err)
					}
					if phase != paxospb.PhaseType_PHASE_PREPARE {
						e.db.ReleaseLocks(request)
						e.removePreparedOnlySequenceNum(i)
					} else {
						log.Infof("[Executor] adding prepared only sequence number %d", i)
						e.addPreparedOnlySequenceNum(i)
					}
					result = results[i]
				case bankpb.Type_TYPE_NOOP:
					log.Warnf("[Executor] Sequence number %d is noop", i)
					result = 0
				case bankpb.Type_TYPE_YSCB_UPDATE, bankpb.Type_TYPE_YCSB_WRITE, bankpb.Type_TYPE_YCSB_DELETE, bankpb.Type_TYPE_YCSB_SCAN:
					benchmarkResult, err = e.ExecuteBenchmarkTransaction(request)
					if err != nil {
						log.Warn(err)
					}
				default:
					log.Fatalf("[Executor] Unknown transaction type: %s", request.Transaction.Type)
					result = -1
				}

				// Add to executed log
				for _, p := range phases {
					e.stateLog.SetExecuted(i, p)
				}

				// Don't update result if only prepare phase
				if phase != paxospb.PhaseType_PHASE_PREPARE {
					log.Infof("[Executor] Adding result to dedup table for sequence number %d, sender %d, timestamp %d, result %d", i, request.Sender, request.Timestamp, result)
					e.dedupTable.AddResult(i, request.Sender, request.Timestamp, result)

					// Add benchmark result to dedup table
					if request.Transaction.Type == bankpb.Type_TYPE_YCSB_WRITE || request.Transaction.Type == bankpb.Type_TYPE_YSCB_UPDATE || request.Transaction.Type == bankpb.Type_TYPE_YCSB_DELETE || request.Transaction.Type == bankpb.Type_TYPE_YCSB_SCAN {
						e.dedupTable.AddBenchmarkResult(i, request.Sender, request.Timestamp, benchmarkResult)
					}
				}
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
