package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	log "github.com/sirupsen/logrus"

	"github.com/mavleo96/2pc-mavleo96/internal/clientapp"
	"github.com/mavleo96/2pc-mavleo96/internal/config"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
)

func main() {
	// log.SetLevel(log.FatalLevel)
	filePath := flag.String("file", "./testdata/test1.csv", "Path to CSV file")
	workers := flag.Int64("workers", 10, "Number of workers to use")
	flag.Parse()

	// Parse Config
	cfg, err := config.ParseConfig("./configs/config.yaml")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(cfg)

	// Create map of cluster structs
	// Note: this object is shared by clients
	clusterMap, err := models.GetClusterMap(cfg.Nodes, cfg.Accounts)
	log.Infof("Cluster map: %v", clusterMap)
	if err != nil {
		log.Fatal(err)
	}
	nodeMap, err := utils.MergeMaps(utils.Values(clusterMap)...)
	log.Infof("Node map: %v", nodeMap)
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
	testSets, err := clientapp.ParseRecords(records, nodeMap)
	if err != nil {
		log.Fatal(err)
	}
	// for _, testSet := range testSets {
	// 	fmt.Println("Test Set Number: ", testSet.SetNumber)
	// 	fmt.Println("Live: ", nodeStringSlice(testSet.Live))
	// 	for i, transactionList := range testSet.TransactionsLists {
	// 		fmt.Println("Transaction List: ", i)
	// 		for _, transaction := range *transactionList {
	// 			fmt.Println(transaction)
	// 		}
	// 		if i < len(testSet.Overrides) {
	// 			fmt.Printf("Override: %s(%s)\n", testSet.Overrides[i].OverrideType, testSet.Overrides[i].Node.ID)
	// 		}
	// 	}
	// }

	// Create main context and channel for test sets
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testSetCh := make(chan clientapp.TestSet)
	wg := sync.WaitGroup{}
	wg.Go(func() { clientapp.Coordinator(ctx, *workers, clusterMap, testSetCh) })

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
		if strings.HasPrefix(cmd, "print balance") {
			var err error
			n := strings.TrimPrefix(cmd, "print balance")
			n = strings.TrimSpace(n)
			arg, err = strconv.ParseInt(n, 10, 64)
			if err != nil {
				log.Warn(err)
				continue interactionLoop
			}
			cmd = "print balance"
			if arg < 0 {
				log.Warn("Invalid argument for print balance")
				continue interactionLoop
			}
		}

		// Execute command
		switch cmd {
		case "next":
			log.Info("Next command received")
			testSetIndex++
			if testSetIndex == int64(len(testSets)) {
				break interactionLoop
			}
			testSetCh <- *testSets[testSetIndex]
		case "print balance":
			log.Infof("Print balance command received for test set %d", testSetIndex+1)
			// clientapp.SendPrintLogCommand(nodeMap, setNum.N1)
		case "print db":
			clientapp.SendPrintDBCommand(nodeMap, testSetIndex+1)
		case "print view":
			log.Infof("Print view command received for test set %d", testSetIndex+1)
			// clientapp.SendPrintStatusCommand(nodeMap, setNum.N1, setNum.N2)
		case "print performance":
			log.Infof("Print performance command received for test set %d", testSetIndex+1)
			// clientapp.SendPrintViewCommand(nodeMap, setNum.N1)
		case "print reshard":
			log.Infof("Print reshard command received for test set %d", testSetIndex+1)
		case "print status":
			clientapp.SendPrintStatusCommand(nodeMap, testSetIndex+1, 0)
		case "reset":
			log.Info("Reset command received")
			// for _, clientID := range cfg.Clients {
			// 	resetChannels[clientID] <- true
			// }
			// clientapp.SendResetCommand(nodeMap)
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

// // nodeStringSlice returns a slice of strings representing the IDs of the nodes
// func nodeStringSlice(nodes []*models.Node) []string {
// 	nodeStrings := make([]string, 0)
// 	for _, node := range nodes {
// 		nodeStrings = append(nodeStrings, node.ID)
// 	}
// 	return nodeStrings
// }
