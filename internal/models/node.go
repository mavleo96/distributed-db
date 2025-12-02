package models

import (
	"github.com/mavleo96/2pc-mavleo96/internal/config"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// Node represents a node in the distributed system
type Node struct {
	ID          string  `yaml:"id"`
	ClusterID   string  `yaml:"clusterid"`
	Address     string  `yaml:"address"`
	Accounts    []int64 `yaml:"accounts"`
	BankClient  bankpb.BankNodeClient
	PaxosClient paxospb.PaxosNodeClient
	Close       func() error
}

// GetClusterMap creates a map of nodes from a map of node configurations
func GetClusterMap(nodeConfig map[string]*config.NodeEntry, accountConfig map[string]*config.AccountRange) (map[string]map[string]*Node, error) {
	clusterMap := make(map[string]map[string]*Node)

	for id, nodeConfig := range nodeConfig {
		clusterID := nodeConfig.ClusterID
		nodeMap, ok := clusterMap[clusterID]
		if !ok {
			nodeMap = make(map[string]*Node)
			clusterMap[clusterID] = nodeMap
		}

		// Connect to node
		conn, err := utils.Connect(nodeConfig.Address)
		if err != nil {
			return nil, err
		}
		nodeBankClient := bankpb.NewBankNodeClient(conn)
		nodePaxosClient := paxospb.NewPaxosNodeClient(conn)

		// Create node struct
		nodeMap[id] = &Node{
			ID:          id,
			ClusterID:   clusterID,
			Address:     nodeConfig.Address,
			BankClient:  nodeBankClient,
			PaxosClient: nodePaxosClient,
			Accounts:    utils.Range(accountConfig[clusterID].Start, accountConfig[clusterID].End+1),
			Close:       func() error { return conn.Close() },
		}
	}
	return clusterMap, nil
}
