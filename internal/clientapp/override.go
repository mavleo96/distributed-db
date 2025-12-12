package clientapp

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/reshard"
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
		// Merge balances, handling duplicates by taking the first value encountered
		// (balances should be consistent across nodes, so duplicates are expected)
		for accountID, balance := range resp.Balances {
			if _, exists := masterBalances[accountID]; !exists {
				masterBalances[accountID] = balance
			}
			// If duplicate exists, we keep the first value (balances should be the same anyway)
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

// PerformResharding performs the complete resharding process:
// 1. Computes new shard map based on transactions
// 2. Displays changes
// 3. Gets balances from all nodes
// 4. Sends new shard map and balances to all nodes
// 5. Updates the local shard map thread-safely
func PerformResharding(shardMap map[int64]string, shardMapMutex *sync.RWMutex, masterNodeMap models.NodeMap, transactions []*bankpb.Transaction, testSetIndex int64) error {
	log.Infof("Resharding test set %d with %d transactions", testSetIndex+1, len(transactions))

	// Compute new shard map
	newShardMap := reshard.Reshard(shardMap, transactions)
	log.Infof("Resharding computation complete")

	// Compute and display changes
	changes := reshard.ComputeChangesInPartitionMapping(shardMap, newShardMap)
	log.Infof("Changes in partition mapping complete")
	printChangesInPartitionMapping(changes, newShardMap)

	// Complete resharding by sending updates to all nodes
	log.Infof("Starting resharding update to all nodes...")

	// Get current balances from all nodes
	masterBalances, err := SendReshardRequestGetCommand(masterNodeMap)
	if err != nil {
		log.Errorf("Error getting balances from nodes: %v", err)
		return err
	}
	log.Infof("Retrieved balances from all nodes")

	// Send new shard map and balances to all nodes
	err = SendReshardRequestPutCommand(masterNodeMap, newShardMap, masterBalances)
	if err != nil {
		log.Errorf("Error sending reshard request to nodes: %v", err)
		return err
	}
	log.Infof("Resharding update sent to all nodes successfully")

	// Update local shard map by copying new values into existing map
	// This ensures Coordinator (which has a reference to shardMap) sees the updates
	shardMapMutex.Lock()
	for k, v := range newShardMap {
		shardMap[k] = v
	}
	// Remove any keys that are in old shardMap but not in newShardMap
	for k := range shardMap {
		if _, exists := newShardMap[k]; !exists {
			delete(shardMap, k)
		}
	}
	shardMapMutex.Unlock()
	log.Infof("Resharding complete - local shard map updated (Coordinator will see changes)")

	return nil
}

// printChangesInPartitionMapping prints the changes in partition mapping and new cluster sizes
func printChangesInPartitionMapping(changes map[int64][]string, newShardMap map[int64]string) {
	fmt.Println("Changes in partition mapping:")
	for accountID, clusterIDs := range changes {
		fmt.Printf("%d: %s -> %s\n", accountID, clusterIDs[0], clusterIDs[1])
	}
	fmt.Println("")
	fmt.Println("New cluster size:")
	clusterSize := make(map[string]int)
	for _, clusterID := range newShardMap {
		clusterSize[clusterID]++
	}
	for clusterID, size := range clusterSize {
		fmt.Printf("%s: %d accounts\n", clusterID, size)
	}
	fmt.Println("")
}

// // nodeStringSlice returns a slice of strings representing the IDs of the nodes
// func nodeStringSlice(nodes []*models.Node) []string {
// 	nodeStrings := make([]string, 0)
// 	for _, node := range nodes {
// 		nodeStrings = append(nodeStrings, node.ID)
// 	}
// 	return nodeStrings
// }
