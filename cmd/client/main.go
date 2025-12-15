package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	log "github.com/sirupsen/logrus"

	"github.com/mavleo96/2pc-mavleo96/internal/appconfig"
	"github.com/mavleo96/2pc-mavleo96/internal/clientapp"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

func main() {
	// log.SetLevel(log.FatalLevel)
	filePath := flag.String("file", "./testdata/test1.csv", "Path to CSV file")
	argWorkers := flag.Int64("workers", 10, "Number of workers to use")
	argInitBalance := flag.Int64("init_balance", 10, "Initial balance for each account")
	argNumAccounts := flag.Int("num_accounts", 9000, "Number of accounts to create")
	flag.Parse()

	var workers int64
	var initBalance int64
	var numAccounts int
	if argWorkers != nil {
		workers = *argWorkers
	}
	if argInitBalance != nil {
		initBalance = *argInitBalance
	}
	if argNumAccounts != nil {
		numAccounts = *argNumAccounts
	}

	// Parse Config
	cfg, err := appconfig.ParseSystemConfig("./configs/config.yaml")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(cfg)

	// Create map of cluster structs
	clusterMap, err := appconfig.GetClusterMap(cfg.Nodes)
	if err != nil {
		log.Fatal(err)
	}
	masterNodeMap, err := appconfig.ClusterMapToMasterNodeMap(clusterMap)
	if err != nil {
		log.Fatal(err)
	}

	// Parse Transactions
	// The entire csv file is loaded into memory and transactions are queued by
	// client and set number like preserving the order for each client.
	records, err := clientapp.ReadCSV(*filePath)
	if err != nil {
		log.Fatal(err)
	}
	testSets, err := clientapp.ParseRecords(records, masterNodeMap)
	if err != nil {
		log.Fatal(err)
	}

	// Initialize shard map and balances map
	clusterIDs := utils.Keys(clusterMap)
	slices.Sort(clusterIDs)
	shardMap := make(map[int64]string)
	shardMapMutex := sync.RWMutex{} // Protect shardMap for thread-safe access
	balances := make(map[int64]int64)
	accountsPerCluster := numAccounts / len(clusterIDs)
	for i, accountID := range utils.Range(1, int64(numAccounts)+1) {
		shardMap[accountID] = clusterIDs[i/accountsPerCluster]
		balances[accountID] = initBalance
	}

	// Create main context and channel for test sets
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testSetCh := make(chan clientapp.TestSet)
	defer close(testSetCh)
	resetCh := make(chan bool)
	defer close(resetCh)
	performanceMetrics := clientapp.CreatePerformanceMetrics()
	wg := sync.WaitGroup{}
	wg.Go(func() {
		clientapp.Coordinator(ctx, workers, clusterMap, shardMap, &shardMapMutex, testSetCh, resetCh, performanceMetrics)
	})

	// Main interaction loop
	// This loop is used to interact with the user and execute commands
	// to control the execution of the test sets and log the results.
	log.Info("Main: Main interaction loop started")
	scanner := bufio.NewScanner(os.Stdin)
	testSetIndex := int64(-1)
interactionLoop:
	for {
		// Read command from stdin
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				log.Panic(err)
			}
		}
		cmd := strings.TrimSpace(scanner.Text())

		// If command contains "print balance", then parse the argument
		var arg int64
		if strings.HasPrefix(cmd, "print balance") || strings.HasPrefix(cmd, "balance") {
			var n string
			var err error
			idx := strings.LastIndex(cmd, " ")
			cmd, n = cmd[:idx], cmd[idx+1:]
			arg, err = strconv.ParseInt(n, 10, 64)
			if err != nil {
				log.Warn(err)
				continue interactionLoop
			}
			if arg < 0 {
				log.Warn("Invalid argument for print balance")
				continue interactionLoop
			}
		}

		// Execute command
		switch cmd {
		case "init accounts", "init":
			log.Info("Init accounts command received")
			clientapp.SendInitAccountsCommand(masterNodeMap, shardMap, balances)
			continue interactionLoop
		case "next":
			log.Info("Next command received")
			testSetIndex++
			if testSetIndex == int64(len(testSets)) {
				break interactionLoop
			}
			// Reconfigure nodes to active
			clientapp.ReconfigureNodes(masterNodeMap, testSets[testSetIndex].Live)
			testSetCh <- *testSets[testSetIndex]
		case "print log", "log":
			clientapp.SendPrintLogCommand(masterNodeMap, testSetIndex+1)
		case "print balance", "balance":
			shardMapMutex.RLock()
			clusterID := shardMap[arg]
			shardMapMutex.RUnlock()
			nodeMap := clusterMap[clusterID]
			balances, err := clientapp.SendPrintBalanceCommand(nodeMap, testSetIndex+1, arg)
			if err != nil {
				log.Warnf("Error sending print balance command: %v", err)
				continue interactionLoop
			}
			dbState := make(map[string]map[int64]int64)
			for nodeID, balance := range balances {
				dbState[nodeID] = map[int64]int64{arg: balance}
			}
			printAccountBalancesForCluster(clusterID, utils.Keys(nodeMap), []int64{arg}, dbState)
		case "print db", "db":
			if testSetIndex == -1 {
				log.Warn("Test set not executed yet")
				continue interactionLoop
			}
			flattenedTransactions := flattenTransactionsList(testSets[testSetIndex].TransactionsLists)
			modifiedAccounts := getModifiedAccounts(flattenedTransactions)
			dbState, err := clientapp.SendPrintDBCommand(masterNodeMap, testSetIndex+1)
			if err != nil {
				log.Warnf("Error sending print db command: %v", err)
				continue interactionLoop
			}
			prettyPrintDBState(testSetIndex, dbState, modifiedAccounts, clusterMap, shardMap, &shardMapMutex)
		case "print status", "status":
			clientapp.SendPrintStatusCommand(masterNodeMap, testSetIndex+1, 0)
		case "print view", "view":
			clientapp.SendPrintViewCommand(masterNodeMap, testSetIndex+1)
		case "print performance", "performance":
			log.Infof("Printing performance metrics for test set %d", testSetIndex+1)
			clientapp.PrintPerformanceMetrics(performanceMetrics)
		case "print reshard", "reshard":
			log.Infof("Print reshard command received for test set %d", testSetIndex+1)
			if testSetIndex == -1 {
				log.Warn("Test set not executed yet")
				continue interactionLoop
			}
			flattenedTransactions := flattenTransactionsList(testSets[testSetIndex].TransactionsLists)
			err := clientapp.PerformResharding(shardMap, &shardMapMutex, masterNodeMap, flattenedTransactions, testSetIndex)
			if err != nil {
				log.Errorf("Resharding failed: %v", err)
				continue interactionLoop
			}
		case "reset":
			resetCh <- true
			performanceMetrics.Reset()
			clientapp.SendResetCommand(masterNodeMap, initBalance)
		case "skip":
			testSetIndex++
			log.Infof("Skipping test set %d", testSets[testSetIndex].SetNumber)
			if testSetIndex == int64(len(testSets)) {
				break interactionLoop
			}
		case "exit":
			break interactionLoop
		default:
			continue interactionLoop
		}
	}

	cancel()
	wg.Wait()
	log.Info("Main: Main routine exiting...")
}

func flattenTransactionsList(transactions [][]*bankpb.Transaction) []*bankpb.Transaction {
	flattenedTransactions := make([]*bankpb.Transaction, 0)
	for _, transaction := range transactions {
		flattenedTransactions = append(flattenedTransactions, transaction...)
	}
	return flattenedTransactions
}

func getModifiedAccounts(transactions []*bankpb.Transaction) []int64 {
	modifiedAccounts := utils.NewSet[int64]()
	for _, transaction := range transactions {
		if transaction.Type == bankpb.Type_TYPE_SEND {
			modifiedAccounts.Add(transaction.Sender)
			modifiedAccounts.Add(transaction.Receiver)
		}
	}
	modifiedAccountsSlice := modifiedAccounts.Elements()
	slices.Sort(modifiedAccountsSlice)
	return modifiedAccountsSlice
}

func printAccountBalancesForCluster(clusterID string, nodeIDs []string, accountIDs []int64, dbState map[string]map[int64]int64) {
	if len(accountIDs) == 0 {
		return
	}

	slices.Sort(nodeIDs)
	slices.Sort(accountIDs)

	// Print cluster ID
	fmt.Printf("%s\n", clusterID)

	// Print header row
	fmt.Printf("%-12s", "account id")
	for _, nodeID := range nodeIDs {
		fmt.Printf(" %-3s", nodeID)
	}
	fmt.Println("")

	// Print each account with balances from all nodes
	for _, accountID := range accountIDs {
		fmt.Printf("%-12d", accountID)
		for _, nodeID := range nodeIDs {
			var balance int64
			if dbState[nodeID] != nil {
				balance = dbState[nodeID][accountID]
			}
			fmt.Printf(" %-3d", balance)
		}
		fmt.Println("")
	}
	fmt.Println("")
}

func prettyPrintDBState(testSetIndex int64, dbState map[string]map[int64]int64, modifiedAccounts []int64, clusterMap models.ClusterNodeMap, shardMap map[int64]string, shardMapMutex *sync.RWMutex) {
	// Sort cluster IDs for consistent output
	clusterIDs := utils.Keys(clusterMap)
	slices.Sort(clusterIDs)

	fmt.Println("Printing DB for test set", testSetIndex+1)

	for _, clusterID := range clusterIDs {
		nodeMap := clusterMap[clusterID]
		nodeIDs := utils.Keys(nodeMap)
		slices.Sort(nodeIDs)

		// Get accounts that belong to this cluster
		var clusterAccounts []int64
		for _, accountID := range modifiedAccounts {
			shardMapMutex.RLock()
			accountClusterID := shardMap[accountID]
			shardMapMutex.RUnlock()
			if accountClusterID == clusterID {
				clusterAccounts = append(clusterAccounts, accountID)
			}
		}

		printAccountBalancesForCluster(clusterID, nodeIDs, clusterAccounts, dbState)
	}
}
