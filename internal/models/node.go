package models

import (
	"github.com/mavleo96/2pc-mavleo96/internal/config"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
)

// Node represents a node in the distributed system
type Node struct {
	ID          string `yaml:"id"`
	ClusterID   string `yaml:"clusterid"`
	Address     string `yaml:"address"`
	BankClient  bankpb.BankNodeClient
	PaxosClient paxospb.PaxosNodeClient
	TwoPCClient twopcpb.TwoPCNodeClient
	Close       func() error
}

type NodeMap map[string]*Node
type ClusterNodeMap map[string]NodeMap

// GetClusterMap creates a map of nodes from a map of node configurations
func GetClusterMap(nodeConfig map[string]*config.NodeEntry, accountConfig map[string]*config.AccountRange) (ClusterNodeMap, error) {
	clusterMap := make(ClusterNodeMap)

	for id, nodeConfig := range nodeConfig {
		clusterID := nodeConfig.ClusterID
		peerNodeMap, ok := clusterMap[clusterID]
		if !ok {
			peerNodeMap = make(NodeMap)
			clusterMap[clusterID] = peerNodeMap
		}

		// Connect to node
		conn, err := utils.Connect(nodeConfig.Address)
		if err != nil {
			return nil, err
		}
		nodeBankClient := bankpb.NewBankNodeClient(conn)
		nodePaxosClient := paxospb.NewPaxosNodeClient(conn)
		nodeTwoPCClient := twopcpb.NewTwoPCNodeClient(conn)

		// Create node struct
		peerNodeMap[id] = &Node{
			ID:          id,
			ClusterID:   clusterID,
			Address:     nodeConfig.Address,
			BankClient:  nodeBankClient,
			PaxosClient: nodePaxosClient,
			TwoPCClient: nodeTwoPCClient,
			Close:       func() error { return conn.Close() },
		}
	}
	return clusterMap, nil
}

// GetShardMap creates a map of shards from a map of account configurations
func GetShardMap(accountConfig map[string]*config.AccountRange) (map[string][]int64, error) {
	shardMap := make(map[string][]int64)

	for clusterID, accountConfig := range accountConfig {
		shardMap[clusterID] = utils.Range(accountConfig.Start, accountConfig.End+1)
	}
	return shardMap, nil
}

// ClusterMapToNodeMap converts a cluster map to a node map
func ClusterMapToNodeMap(clusterMap ClusterNodeMap) (NodeMap, error) {
	var maps []map[string]*Node
	for _, m := range utils.Values(clusterMap) {
		maps = append(maps, m)
	}
	nodeMap, err := utils.MergeMaps(maps...)
	if err != nil {
		return nil, err
	}
	return nodeMap, nil
}
