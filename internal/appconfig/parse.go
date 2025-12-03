package appconfig

import (
	"os"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	"gopkg.in/yaml.v3"
)

// ParseSystemConfig parses the config file and returns a SystemConfig struct
func ParseSystemConfig(cfgPath string) (*SystemConfig, error) {
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return &SystemConfig{}, err
	}
	var cfg SystemConfig
	err = yaml.Unmarshal(data, &cfg)
	if err != nil {
		return &SystemConfig{}, err
	}

	return &cfg, nil
}

// GetClusterMap creates a map of nodes from a map of node configurations
func GetClusterMap(nodeConfig map[string]*NodeConfigEntry) (models.ClusterNodeMap, error) {
	clusterMap := make(models.ClusterNodeMap)

	for id, nodeConfig := range nodeConfig {
		clusterID := nodeConfig.ClusterID
		peerNodeMap, ok := clusterMap[clusterID]
		if !ok {
			peerNodeMap = make(models.NodeMap)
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
		peerNodeMap[id] = &models.Node{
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
func GetShardMap(accountConfig map[string]*AccountRangeConfigEntry) (map[string][]int64, error) {
	shardMap := make(map[string][]int64)

	for clusterID, accountConfig := range accountConfig {
		shardMap[clusterID] = utils.Range(accountConfig.Start, accountConfig.End+1)
	}
	return shardMap, nil
}

// ClusterMapToMasterNodeMap converts a cluster map to a master node map
func ClusterMapToMasterNodeMap(clusterMap models.ClusterNodeMap) (models.NodeMap, error) {
	var maps []map[string]*models.Node
	for _, m := range utils.Values(clusterMap) {
		maps = append(maps, m)
	}
	nodeMap, err := utils.MergeMaps(maps...)
	if err != nil {
		return nil, err
	}
	return nodeMap, nil
}
