package clientapp

import (
	"context"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
)

// SendPrintLogCommand sends a print log command to all nodes
func SendPrintLogCommand(nodeMap map[string]*models.Node, testSet int64) error {
	log.Info("Print log command received")
	for _, node := range nodeMap {
		go func(n *models.Node) {
			_, err := n.PaxosClient.PrintLog(context.Background(), &emptypb.Empty{})
			if err != nil {
				log.Warnf("Error sending print log command to node %s: %v", n.ID, err)
			}
		}(node)
	}
	return nil
}

// SendPrintBalanceCommand sends a print balance command to all nodes and returns the balances
func SendPrintBalanceCommand(nodeMap map[string]*models.Node, testSet int64, accountID int64) (map[string]int64, error) {
	log.Info("Print balance command received")
	balances := make(map[string]int64)
	keys := utils.Keys(nodeMap)
	slices.Sort(keys)
	for _, nodeID := range keys {
		node := nodeMap[nodeID]
		resp, err := node.BankClient.PrintBalance(context.Background(), &bankpb.PrintRequestMessage{TestSet: testSet, Parameter: accountID})
		if err != nil {
			log.Warnf("Error sending print balance command to node %s: %v", node.ID, err)
			continue
		}
		balances[nodeID] = resp.Value
	}
	return balances, nil
}

// SendPrintDBCommand sends a print db command to all nodes
func SendPrintDBCommand(nodeMap map[string]*models.Node, testSet int64) (map[string]map[int64]int64, error) {
	log.Info("Print db command received")
	dbState := make(map[string]map[int64]int64)
	for _, node := range nodeMap {
		resp, err := node.BankClient.PrintDB(context.Background(), &bankpb.PrintRequestMessage{TestSet: testSet})
		if err != nil {
			log.Warnf("Error sending print db command to node %s: %v", node.ID, err)
			continue
		}
		dbState[node.ID] = resp.Balances
	}
	return dbState, nil
}

// SendPrintStatusCommand sends a print status command to all nodes
func SendPrintStatusCommand(nodeMap map[string]*models.Node, testSet int64, sequenceNum int64) error {
	if sequenceNum == 0 {
		log.Infof("Print status command received for all sequence numbers")
	} else {
		log.Infof("Print status command received for %d", sequenceNum)
	}
	for _, node := range nodeMap {
		go func(n *models.Node) {
			_, err := n.BankClient.PrintStatus(context.Background(), &bankpb.PrintRequestMessage{TestSet: testSet, Parameter: sequenceNum})
			if err != nil {
				log.Warnf("Error sending print status command to node %s: %v", n.ID, err)
			}
		}(node)
	}
	return nil
}

// SendPrintViewCommand sends a print view command to all nodes
func SendPrintViewCommand(nodeMap map[string]*models.Node, testSet int64) error {
	log.Info("Print view command received")
	for _, node := range nodeMap {
		go func(n *models.Node) {
			_, err := n.BankClient.PrintView(context.Background(), &bankpb.PrintRequestMessage{TestSet: testSet})
			if err != nil {
				log.Warnf("Error sending print view command to node %s: %v", n.ID, err)
			}
		}(node)
	}
	return nil
}
