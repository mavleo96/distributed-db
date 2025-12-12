package clientapp

import (
	"context"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/appconfig"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

// Coordinator is the main function that runs the test set loop
func Coordinator(ctx context.Context, workers int64, clusterMap models.ClusterNodeMap, shardMap map[int64]string, shardMapMutex *sync.RWMutex, testSetCh chan TestSet, resetCh chan bool, performanceMetrics *PerformanceMetrics) {
	// Initialize leader node for each cluster
	leaderMutex := sync.RWMutex{}
	leaderNodes := make(map[string]string)
	for clusterID, clusterNodes := range clusterMap {
		leaderNodes[clusterID] = utils.Min(utils.Keys(clusterNodes))
	}
	timestampMutex := sync.Mutex{}
	timestampMap := make(map[int64]int64)
	log.Infof("Main: Leader nodes: %v", leaderNodes)

	activeCountMutex := sync.Mutex{}
	activeCount := int64(0)

	signalCh := make(chan int64)

	// Process transaction function
	process := func(funcCtx context.Context, workerID int64, t *bankpb.Transaction) {
		sender := t.Sender

		// Identify cluster and leader node
		shardMapMutex.RLock()
		clusterID := shardMap[sender]
		shardMapMutex.RUnlock()
		cluster := clusterMap[clusterID]
		leaderMutex.RLock()
		leaderNode := leaderNodes[clusterID]
		leaderMutex.RUnlock()

		// Assign timestamp to transaction
		timestampMutex.Lock()
		timestamp := time.Now().UnixMilli()
		if timestamp <= timestampMap[sender] {
			timestamp = timestampMap[sender] + 1
		}
		timestampMap[sender] = timestamp
		timestampMutex.Unlock()

		// Process transaction
		timeStart := time.Now()
		response, err := ProcessTransaction(funcCtx, workerID, t, cluster, leaderNode, timestamp)
		if err != nil {
			log.Errorf("Error processing transaction: %v", err)
			return
		}
		timeEnd := time.Now()
		latency := timeEnd.Sub(timeStart)
		performanceMetrics.AddLatency(latency)

		// Update leader node
		leaderMutex.RLock()
		leaderNode = leaderNodes[clusterID]
		leaderMutex.RUnlock()
		if leaderNode == response.B.NodeID {
			signalCh <- workerID
			return
		}
		leaderMutex.Lock()
		leaderNodes[clusterID] = response.B.NodeID
		log.Warnf("Worker %d: Leader node updated to %s for cluster %s", workerID, response.B.NodeID, clusterID)
		leaderMutex.Unlock()
		signalCh <- workerID
	}

	// Initialize transaction list index and index
	var testSet TestSet
	var currTransactionListIndex int
	var nextTransactionIndex int
	var testSetCtx context.Context
	var testSetCancel context.CancelFunc

assignLoop:
	for {
		select {
		case <-ctx.Done():
			log.Info("Main: Coordinator context done")
			testSetCancel()
			return

		case <-resetCh:
			// performanceMetrics.Stop()
			log.Info("Main: Coordinator received reset signal")
			testSetCancel()
			activeCountMutex.Lock()
			activeCount = 0
			activeCountMutex.Unlock()
			currTransactionListIndex = 0
			nextTransactionIndex = 0

			// Reset leader map
			leaderMutex.Lock()
			leaderNodes = make(map[string]string)
			for clusterID, clusterNodes := range clusterMap {
				leaderNodes[clusterID] = utils.Min(utils.Keys(clusterNodes))
			}
			leaderMutex.Unlock()
			// Reset timestamp map
			timestampMutex.Lock()
			timestampMap = make(map[int64]int64)
			timestampMutex.Unlock()

		case testSet = <-testSetCh:
			log.Infof("Main: Test set %d started", testSet.SetNumber)
			currTransactionListIndex = 0
			nextTransactionIndex = 0
			currTransactionList := testSet.TransactionsLists[currTransactionListIndex]
			performanceMetrics.Start()
			testSetCtx, testSetCancel = context.WithCancel(ctx)

			for {
				// Assign next transaction to idle worker
				if nextTransactionIndex < len(currTransactionList) {
					if activeCount >= workers {
						continue assignLoop
					} else {
						activeCountMutex.Lock()
						// log.Infof("Main: Assigning transaction %d to worker 0", nextTransactionIndex)
						go process(testSetCtx, 0, currTransactionList[nextTransactionIndex])
						activeCount++
						activeCountMutex.Unlock()
					}
					nextTransactionIndex++
				} else { // if all assigned, perform override
					if currTransactionListIndex+1 < len(testSet.TransactionsLists) {
						// log.Infof("Main: current transaction list index: %d, length: %d", currTransactionListIndex, len(testSet.TransactionsLists))
						performOverrideOperation(clusterMap, testSet.Overrides[currTransactionListIndex])
						currTransactionListIndex++
						nextTransactionIndex = 0
						currTransactionList = testSet.TransactionsLists[currTransactionListIndex]
					} else { // if all transaction lists are completed, go to assignLoop
						continue assignLoop
					}
				}
			}

		// case <-workerPool.GetSignalCh():
		case wid := <-signalCh:
			activeCountMutex.Lock()
			activeCount--
			// log.Infof("Main: Coordinator received signal from worker: %d, active count: %d", wid, activeCount)
			activeCountMutex.Unlock()
			// log.Infof("Main: Coordinator received signal from worker: %d", wid)
			// log.Infof("Main: current transaction list index: %d, length: %d", currTransactionListIndex, len(testSet.TransactionsLists))
			currTransactionList := testSet.TransactionsLists[currTransactionListIndex]

			if nextTransactionIndex < len(currTransactionList) {
				if activeCount >= workers {
					continue assignLoop
				} else {
					activeCountMutex.Lock()
					go process(testSetCtx, wid, currTransactionList[nextTransactionIndex])
					activeCount++
					activeCountMutex.Unlock()
				}
				nextTransactionIndex++
			}

			if currTransactionListIndex+1 < len(testSet.TransactionsLists) {
				performOverrideOperation(clusterMap, testSet.Overrides[currTransactionListIndex])
				currTransactionListIndex++
				nextTransactionIndex = 0
			} else {
				activeCountMutex.Lock()
				if activeCount == 0 {
					performanceMetrics.Stop()
				}
				activeCountMutex.Unlock()
				continue assignLoop
			}
		}
	}
}

func performOverrideOperation(clusterMap models.ClusterNodeMap, override Override) {
	time.Sleep(clientTimeout)
	masterNodeMap, err := appconfig.ClusterMapToMasterNodeMap(clusterMap)
	if err != nil {
		log.Fatal(err)
	}
	log.Infof("Main: Performing override operation: %s(%s)", override.OverrideType, override.TargetNodeID)
	switch override.OverrideType {
	case "fail":
		FailNode(masterNodeMap[override.TargetNodeID])
	case "recover":
		RecoverNode(masterNodeMap[override.TargetNodeID])
	case "leader fail":
		LeaderFail(clusterMap[override.TargetClusterID])
	}
}
