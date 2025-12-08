package clientapp

import (
	"context"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// SendInitAccountsCommand sends an init accounts command to all nodes
func SendInitAccountsCommand(nodeMap map[string]*models.Node, shardMap map[int64]string, balances map[int64]int64) error {
	// Split balances by cluster
	clusterBalances := make(map[string]map[int64]int64) // clusterID -> accountID -> balance
	for accountID, balance := range balances {
		clusterID := shardMap[accountID]
		if _, exists := clusterBalances[clusterID]; !exists {
			clusterBalances[clusterID] = make(map[int64]int64)
		}
		clusterBalances[clusterID][accountID] = balance
	}

	// Send init accounts command to each cluster
	for _, node := range nodeMap {
		resp, err := node.BankClient.InitAccountsRequest(context.Background(), &bankpb.AccountMapping{Mapping: shardMap, Balances: clusterBalances[node.ClusterID]})
		if err != nil {
			log.Warnf("Error sending init accounts command to node %s: %v", node.ID, err)
			return err
		}
		if !resp.Value {
			log.Warnf("Error initializing accounts on node %s: %v", node.ID, err)
			return err
		}
	}
	log.Info("Accounts initialized successfully")
	return nil
}

// ReconfigureNodes reconfigures the nodes to the given alive nodes
func ReconfigureNodes(nodeMap models.NodeMap, aliveNodes []string) {
	log.Infof("Reconfiguring nodes to %v", aliveNodes)
	for _, node := range nodeMap {
		status := slices.Contains(aliveNodes, node.ID)
		_, err := node.BankClient.ReconfigureNode(context.Background(), &wrapperspb.BoolValue{Value: status})
		if err != nil {
			log.Warnf("Error reconfiguring node %s: %v", node.ID, err)
		}
	}
}

// LeaderFail overrides the leader of the cluster
func LeaderFail(nodeMap models.NodeMap) {
	log.Infof("Leader failing for cluster %s", utils.Values(nodeMap)[0].ClusterID)
	for _, node := range nodeMap {
		_, err := node.BankClient.LeaderFail(context.Background(), &emptypb.Empty{})
		if err != nil {
			log.Warnf("Error leader failing for node %s: %v", node.ID, err)
		}
	}
}

// FailNode overrides the node to fail
func FailNode(node *models.Node) {
	log.Infof("Failing node %s", node.ID)
	_, err := node.BankClient.Fail(context.Background(), &emptypb.Empty{})
	if err != nil {
		log.Warnf("Error failing node %s: %v", node.ID, err)
	}
}

// RecoverNode overrides the node to recover
func RecoverNode(node *models.Node) {
	log.Infof("Recovering node %s", node.ID)
	_, err := node.BankClient.Recover(context.Background(), &emptypb.Empty{})
	if err != nil {
		log.Warnf("Error recovering node %s: %v", node.ID, err)
	}
}

// SendResetCommand sends a reset command to all nodes
func SendResetCommand(nodeMap models.NodeMap, initBalance int64) {
	log.Info("Node reset command received")
	for _, node := range nodeMap {
		_, err := node.BankClient.ResetNode(context.Background(), &bankpb.ResetRequestMessage{InitBalance: initBalance})
		if err != nil {
			log.Warnf("Error sending reset command to node %s: %v", node.ID, err)
		}
	}
}

// SendReshardRequestGetCommand sends a reshard request get command to all nodes
func SendReshardRequestGetCommand(nodeMap models.NodeMap) (map[int64]int64, error) {
	log.Info("Reshard request get command received")

	masterBalances := make(map[int64]int64)
	for _, node := range nodeMap {
		resp, err := node.BankClient.ReshardRequestGet(context.Background(), &emptypb.Empty{})
		if err != nil {
			log.Warnf("Error sending reshard request get command to node %s: %v", node.ID, err)
			return nil, err
		}
		masterBalances, err = utils.MergeMaps(masterBalances, resp.Balances)
		if err != nil {
			log.Warnf("Error merging balances from node %s: %v", node.ID, err)
			return nil, err
		}
	}
	log.Info("Reshard request get command sent successfully")
	return masterBalances, nil
}

// SendReshardRequestPutCommand sends a reshard request put command to all nodes
func SendReshardRequestPutCommand(nodeMap models.NodeMap, shardMap map[int64]string, balances map[int64]int64) error {
	log.Info("Reshard request put command received")
	for _, node := range nodeMap {
		resp, err := node.BankClient.ReshardRequestPut(context.Background(), &bankpb.AccountMapping{Mapping: shardMap, Balances: balances})
		if err != nil {
			log.Warnf("Error sending reshard request put command to node %s: %v", node.ID, err)
			return err
		}
		if !resp.Value {
			log.Warnf("Error putting balances on node %s: %v", node.ID, err)
			return err
		}
	}
	log.Info("Reshard request put command sent successfully")
	return nil
}

// // nodeStringSlice returns a slice of strings representing the IDs of the nodes
// func nodeStringSlice(nodes []*models.Node) []string {
// 	nodeStrings := make([]string, 0)
// 	for _, node := range nodes {
// 		nodeStrings = append(nodeStrings, node.ID)
// 	}
// 	return nodeStrings
// }
