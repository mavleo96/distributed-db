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
		_, err := node.BankClient.ResetNode(context.Background(), &bankpb.ResetRequest{InitBalance: initBalance})
		if err != nil {
			log.Warnf("Error sending reset command to node %s: %v", node.ID, err)
		}
	}
}

// // nodeStringSlice returns a slice of strings representing the IDs of the nodes
// func nodeStringSlice(nodes []*models.Node) []string {
// 	nodeStrings := make([]string, 0)
// 	for _, node := range nodes {
// 		nodeStrings = append(nodeStrings, node.ID)
// 	}
// 	return nodeStrings
// }
