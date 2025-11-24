package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/mavleo96/2pc-mavleo96/internal/clientapp"
	"github.com/mavleo96/2pc-mavleo96/internal/config"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
)

func main() {
	// log.SetLevel(log.FatalLevel)
	filePath := flag.String("file", "./testdata/test1.csv", "Path to CSV file")
	flag.Parse()

	// Parse Config
	cfg, err := config.ParseConfig("./configs/config.yaml")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(cfg)

	// Create map of node structs
	// Note: this object is shared by clients
	nodeMap, err := models.GetNodeMap(cfg.Nodes)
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
	for _, testSet := range testSets {
		fmt.Println("Test Set Number: ", testSet.SetNumber)
		fmt.Println("Live: ", nodeStringSlice(testSet.Live))
		for i, transactionList := range testSet.TransactionsLists {
			fmt.Println("Transaction List: ", i)
			for _, transaction := range *transactionList {
				fmt.Println(transaction)
			}
			if i < len(testSet.Overrides) {
				fmt.Printf("Override: %s(%s)\n", testSet.Overrides[i].OverrideType, testSet.Overrides[i].Node.ID)
			}
		}
	}
}

// nodeStringSlice returns a slice of strings representing the IDs of the nodes
func nodeStringSlice(nodes []*models.Node) []string {
	nodeStrings := make([]string, 0)
	for _, node := range nodes {
		nodeStrings = append(nodeStrings, node.ID)
	}
	return nodeStrings
}
