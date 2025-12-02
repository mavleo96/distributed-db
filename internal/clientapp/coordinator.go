package clientapp

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

func Coordinator(ctx context.Context, workers int64, clusterMap models.ClusterNodeMap, shardMap map[string][]int64, testSetCh chan TestSet) {
	// Initialize leader node for each cluster
	leaderMutex := sync.RWMutex{}
	leaderNodes := make(map[string]string)
	for clusterID, clusterNodes := range clusterMap {
		leaderNodes[clusterID] = utils.Min(utils.Keys(clusterNodes))
	}
	timestampMutex := sync.Mutex{}
	timestampMap := make(map[int64]int64)
	log.Infof("Main: Leader nodes: %v", leaderNodes)

	// Process transaction function
	process := func(workerID int64, data any) (any, error) {
		t := data.(*bankpb.Transaction)
		sender := t.Sender

		// Identify cluster and leader node
		var leaderNode string
		var clusterID string
		var cluster map[string]*models.Node
		for cid, accounts := range shardMap {
			if slices.Contains(accounts, sender) {
				leaderMutex.RLock()
				leaderNode = leaderNodes[cid]
				leaderMutex.RUnlock()
				clusterID = cid
				cluster = clusterMap[cid]
				break
			}
		}

		// Assign timestamp to transaction
		timestampMutex.Lock()
		timestamp := time.Now().UnixMilli()
		if timestamp <= timestampMap[sender] {
			timestamp = timestampMap[sender] + 1
		}
		timestampMap[sender] = timestamp
		timestampMutex.Unlock()

		// Process transaction
		response, err := ProcessTransaction(t, cluster, leaderNode, timestamp)
		if err != nil {
			log.Errorf("Error processing transaction: %v", err)
			return nil, err
		}

		// Update leader node
		leaderMutex.RLock()
		leaderNode = leaderNodes[clusterID]
		leaderMutex.RUnlock()
		if leaderNode == response.B.NodeID {
			return response, nil
		}
		leaderMutex.Lock()
		leaderNodes[clusterID] = response.B.NodeID
		log.Warnf("Worker %d: Leader node updated to %s for cluster %s", workerID, response.B.NodeID, clusterID)
		leaderMutex.Unlock()
		return response, nil
	}

	// Create a worker pool
	workerPool := NewWorkerPool(workers, process)
	defer workerPool.Close()

	// Initialize transaction list index and index
	var testSet TestSet
	var transactionListIndex int
	var transactionIndex int

assignLoop:
	for {
		select {
		case <-ctx.Done():
			log.Info("Main: Coordinator context done")
			return
		case testSet = <-testSetCh:
			log.Infof("Main: Test set %d started", testSet.SetNumber)
			transactionListIndex = 0
			transactionIndex = 0
			workerPool.Start()
		case workerID := <-workerPool.GetSignalCh():
			// log.Infof("Main: Coordinator received signal from worker: %d", workerID)

			// If all transaction are assigned to workers, wait for all workers to complete
			if transactionIndex == len(testSet.TransactionsLists[transactionListIndex]) {
				// Wait for all workers to complete
				if workerPool.GetActiveCount() > 0 {
					// log.Infof("Main: %d workers are still active", workerPool.GetActiveCount())
					continue assignLoop
				}
				log.Info("Main: All workers completed")

				// If all transaction lists are completed, stop the worker pool and wait for next test set
				if transactionListIndex+1 == len(testSet.TransactionsLists) {
					log.Infof("Main: Test set %d completed", testSet.SetNumber)
					workerPool.Stop()
					continue assignLoop
				}

				// Perform override operation
				overrideType := testSet.Overrides[transactionListIndex].OverrideType
				overrideNode := testSet.Overrides[transactionListIndex].Node.ID
				log.Infof("Main: Performing override operation: %s(%s)", overrideType, overrideNode)

				// Increment transaction list index and reset transaction index
				transactionListIndex++
				transactionIndex = 0
			}

			// Send transaction to worker
			transactionList := testSet.TransactionsLists[transactionListIndex]
			transaction := transactionList[transactionIndex]
			// log.Infof("Main: Sending %d <- %s", workerID, transaction)
			workerPool.GetWorkerCh(workerID) <- transaction

			// Increment transaction index
			transactionIndex++
		}
	}

}
