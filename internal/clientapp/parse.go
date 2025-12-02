package clientapp

import (
	"encoding/csv"
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// ReadCSV reads records from a csv file at given path
func ReadCSV(path string) ([][]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return [][]string{}, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return [][]string{}, err
	}
	return records, nil
}

// ParseRecords parses the records from a csv file and returns a list of test sets
func ParseRecords(records [][]string, nodeMap map[string]*models.Node) ([]*TestSet, error) {
	testSets := make([]*TestSet, 0)

	// Process records
	for i, record := range records {
		if i == 0 {
			continue // skip header row
		}

		// If set number is new, create new test set
		if record[0] != "" {
			// Parse set number
			setNumber, err := strconv.ParseInt(record[0], 10, 64)
			if err != nil {
				return []*TestSet{}, err
			}

			liveNodes := parseNodeString(record[2], nodeMap)
			transactionList := make([]*bankpb.Transaction, 0)
			testSets = append(testSets, &TestSet{
				SetNumber:         setNumber,
				TransactionsLists: [][]*bankpb.Transaction{transactionList},
				Overrides:         make([]Override, 0),
				Live:              liveNodes,
			})

		}
		currentTestSet := utils.LastElement(testSets)

		// If record first element is not "(" then it is an override
		if record[1][0] != '(' {
			override, err := parseOverrideString(record[1], nodeMap)
			if err != nil {
				return []*TestSet{}, err
			}
			currentTestSet.Overrides = append(currentTestSet.Overrides, override)

			// Initialize new transaction list for the next leg of transactions
			transactionList := make([]*bankpb.Transaction, 0)
			currentTestSet.TransactionsLists = append(currentTestSet.TransactionsLists, transactionList)
			continue
		}

		// Parse and append transaction
		t, err := parseTransactionString(record[1])
		if err != nil {
			return []*TestSet{}, err
		}
		lastIdx := len(currentTestSet.TransactionsLists) - 1
		currentTestSet.TransactionsLists[lastIdx] = append(currentTestSet.TransactionsLists[lastIdx], &t)

	}
	return testSets, nil
}

// parseTransactionString parses a transaction string of the format "(Sender, Receiver, Amount)"
func parseTransactionString(s string) (bankpb.Transaction, error) {
	p := strings.Split(strings.Trim(s, "()\""), ", ")

	if len(p) != 1 && len(p) != 3 {
		return bankpb.Transaction{}, errors.New("invalid transaction string: " + s)
	}

	sender, err := strconv.ParseInt(p[0], 10, 64)
	if err != nil {
		return bankpb.Transaction{}, err
	}

	if len(p) == 1 {
		return bankpb.Transaction{
			Type:   bankpb.Type_TYPE_READ,
			Sender: sender,
		}, nil
	}

	receiver, err := strconv.ParseInt(p[1], 10, 64)
	if err != nil {
		return bankpb.Transaction{}, err
	}

	amount, err := strconv.ParseInt(p[2], 10, 64)
	if err != nil {
		return bankpb.Transaction{}, err
	}

	return bankpb.Transaction{
		Type:     bankpb.Type_TYPE_SEND,
		Sender:   sender,
		Receiver: receiver,
		Amount:   amount,
	}, nil
}

// parseNodeString parses a string representation of a list of nodes of the format "[n1, n2, n3]"
func parseNodeString(s string, nodeMap map[string]*models.Node) []*models.Node {
	nodes := make([]*models.Node, 0)

	cleanedString := strings.Trim(s, "[]\"")
	if cleanedString == "" {
		return nodes
	}

	for _, n := range strings.Split(cleanedString, ", ") {
		if node, exists := nodeMap[n]; exists {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// parseOverrideString
func parseOverrideString(s string, nodeMap map[string]*models.Node) (Override, error) {
	cleanedString := strings.Trim(s, " ")
	if cleanedString == "" {
		return Override{}, errors.New("invalid override string: " + s)
	}

	overrideString := string(cleanedString[0])
	nodeString := strings.Trim(cleanedString[1:], "()\"")

	overrideOp := ""
	switch overrideString {
	case "F":
		overrideOp = "fail"
	case "R":
		overrideOp = "recover"
	default:
		return Override{}, errors.New("invalid override string: " + s)
	}

	return Override{
		Node:         nodeMap[nodeString],
		OverrideType: overrideOp,
	}, nil
}
