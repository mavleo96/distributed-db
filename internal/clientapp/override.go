package clientapp

import (
	"context"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ReconfigureNodes reconfigures the nodes to the given alive nodes
func ReconfigureNodes(nodeMap map[string]*models.Node, aliveNodes []*models.Node) {
	log.Infof("Reconfiguring nodes to %v", nodeStringSlice(aliveNodes))
	for _, node := range nodeMap {
		status := slices.ContainsFunc(aliveNodes, func(aliveNode *models.Node) bool {
			return aliveNode.ID == node.ID
		})
		_, err := node.BankClient.ReconfigureNode(context.Background(), &wrapperspb.BoolValue{Value: status})
		if err != nil {
			log.Warnf("Error reconfiguring node %s: %v", node.ID, err)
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
