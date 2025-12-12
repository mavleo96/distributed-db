package clientapp

// // Coordinator is the main function that runs the test set loop
// func CoordinatorOLD(ctx context.Context, workers int64, clusterMap models.ClusterNodeMap, shardMap map[int64]string, testSetCh chan TestSet, resetCh chan bool, performanceMetrics *PerformanceMetrics) {
// 	// Convert cluster map to node map
// 	masterNodeMap, err := appconfig.ClusterMapToMasterNodeMap(clusterMap)
// 	if err != nil {
// 		log.Fatal(err)
// 	}

// 	// Initialize leader node for each cluster
// 	leaderMutex := sync.RWMutex{}
// 	leaderNodes := make(map[string]string)
// 	for clusterID, clusterNodes := range clusterMap {
// 		leaderNodes[clusterID] = utils.Min(utils.Keys(clusterNodes))
// 	}
// 	timestampMutex := sync.Mutex{}
// 	timestampMap := make(map[int64]int64)
// 	log.Infof("Main: Leader nodes: %v", leaderNodes)

// 	// Process transaction function
// 	process := func(ctx context.Context, workerID int64, data any) (any, error) {
// 		t := data.(*bankpb.Transaction)
// 		sender := t.Sender

// 		// Identify cluster and leader node
// 		// TODO: concurrent map access violation
// 		clusterID := shardMap[sender]
// 		cluster := clusterMap[clusterID]
// 		leaderMutex.RLock()
// 		leaderNode := leaderNodes[clusterID]
// 		leaderMutex.RUnlock()

// 		// Assign timestamp to transaction
// 		timestampMutex.Lock()
// 		timestamp := time.Now().UnixMilli()
// 		if timestamp <= timestampMap[sender] {
// 			timestamp = timestampMap[sender] + 1
// 		}
// 		timestampMap[sender] = timestamp
// 		timestampMutex.Unlock()

// 		// Process transaction
// 		timeStart := time.Now()
// 		response, err := ProcessTransaction(ctx, workerID, t, cluster, leaderNode, timestamp)
// 		if err != nil {
// 			log.Errorf("Error processing transaction: %v", err)
// 			return nil, err
// 		}
// 		timeEnd := time.Now()
// 		latency := timeEnd.Sub(timeStart)
// 		performanceMetrics.AddLatency(latency)

// 		// Update leader node
// 		leaderMutex.RLock()
// 		leaderNode = leaderNodes[clusterID]
// 		leaderMutex.RUnlock()
// 		if leaderNode == response.B.NodeID {
// 			return response, nil
// 		}
// 		leaderMutex.Lock()
// 		leaderNodes[clusterID] = response.B.NodeID
// 		log.Warnf("Worker %d: Leader node updated to %s for cluster %s", workerID, response.B.NodeID, clusterID)
// 		leaderMutex.Unlock()
// 		return response, nil
// 	}

// 	// Create a worker pool
// 	workerPool := NewWorkerPool(workers, process)
// 	workerPool.Start()
// 	defer workerPool.Close()

// 	// Initialize transaction list index and index
// 	var testSet TestSet
// 	var currTransactionListIndex int
// 	var currTransactionIndex int

// assignLoop:
// 	for {
// 		select {
// 		case <-ctx.Done():
// 			log.Info("Main: Coordinator context done")
// 			return

// 		case <-resetCh:
// 			log.Info("Main: Coordinator received reset signal")
// 			currTransactionListIndex = 0
// 			currTransactionIndex = 0

// 			// Reset leader map
// 			leaderMutex.Lock()
// 			leaderNodes = make(map[string]string)
// 			for clusterID, clusterNodes := range clusterMap {
// 				leaderNodes[clusterID] = utils.Min(utils.Keys(clusterNodes))
// 			}
// 			leaderMutex.Unlock()
// 			// Reset timestamp map
// 			timestampMutex.Lock()
// 			timestampMap = make(map[int64]int64)
// 			timestampMutex.Unlock()

// 			// Stop and reset all workers
// 			workerPool.Stop()
// 			workerPool.Start()

// 		case testSet = <-testSetCh:
// 			log.Infof("Main: Test set %d started", testSet.SetNumber)
// 			currTransactionListIndex = 0
// 			currTransactionIndex = 0
// 			currTransactionList := testSet.TransactionsLists[currTransactionListIndex]
// 			performanceMetrics.Start()

// 			// Send transactions to idle workers
// 			for {
// 				// If all transactions are assigned, go to assignLoop
// 				if currTransactionIndex == len(currTransactionList) {
// 					continue assignLoop
// 				}
// 				// Atomically find idle worker and get its channel
// 				_, workerCh, ok := workerPool.AssignWork()
// 				if !ok {
// 					// No idle workers available
// 					continue assignLoop
// 				}
// 				transaction := currTransactionList[currTransactionIndex]
// 				// log.Infof("Main: Sending %d <- %s", workerID, transaction)
// 				workerCh <- transaction
// 				currTransactionIndex++
// 			}

// 		case <-workerPool.GetSignalCh():
// 			// log.Infof("Main: Coordinator received signal from worker: %d", wid)
// 			currTransactionList := testSet.TransactionsLists[currTransactionListIndex]

// 			// If all transactions are assigned, go to assignLoop
// 			if currTransactionIndex == len(currTransactionList) {
// 				// Wait for all workers to complete
// 				if workerPool.GetActiveCount() > 0 {
// 					// log.Infof("Main: %d workers are still active", workerPool.GetActiveCount())
// 					continue assignLoop
// 				}
// 				// log.Info("Main: All workers completed")

// 				// If all transaction lists are completed, go to assignLoop and wait for next test set
// 				if currTransactionListIndex+1 == len(testSet.TransactionsLists) {
// 					log.Infof("Main: Test set %d completed", testSet.SetNumber)
// 					performanceMetrics.Stop()
// 					continue assignLoop
// 				}

// 				// Perform Override Operation
// 				override := testSet.Overrides[currTransactionListIndex]
// 				log.Infof("Main: Performing override operation: %s(%s)", override.OverrideType, override.TargetNodeID)
// 				switch override.OverrideType {
// 				case "fail":
// 					FailNode(masterNodeMap[override.TargetNodeID])
// 				case "recover":
// 					RecoverNode(masterNodeMap[override.TargetNodeID])
// 				case "leader fail":
// 					LeaderFail(clusterMap[override.TargetClusterID])
// 				}

// 				// Increment transaction list index and reset transaction index
// 				currTransactionListIndex++
// 				currTransactionIndex = 0
// 				currTransactionList = testSet.TransactionsLists[currTransactionListIndex]
// 			}

// 			// Send transactions to idle workers
// 			for {
// 				// If all transactions are assigned, go to assignLoop
// 				if currTransactionIndex == len(currTransactionList) {
// 					// log.Infof("Main: All transactions are assigned to workers")
// 					continue assignLoop
// 				}
// 				// Atomically find idle worker and get its channel
// 				_, workerCh, ok := workerPool.AssignWork()
// 				if !ok {
// 					// log.Infof("Main: No idle workers found")
// 					continue assignLoop
// 				}
// 				transaction := currTransactionList[currTransactionIndex]
// 				// log.Infof("Main: Sending %d <- %s", workerID, transaction)
// 				workerCh <- transaction
// 				currTransactionIndex++
// 			}
// 		}
// 	}
// }
