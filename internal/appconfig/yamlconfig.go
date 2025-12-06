package appconfig

import "fmt"

// SystemConfig holds the configuration for the distributed system
type SystemConfig struct {
	Nodes map[string]*NodeConfigEntry `yaml:"nodes"`
	DBDir string                      `yaml:"db_dir"`
}

// NodeConfigEntry represents a node entry in the config file
type NodeConfigEntry struct {
	ID        string `yaml:"id"`
	ClusterID string `yaml:"clusterid"`
	Address   string `yaml:"address"`
}

func (n *NodeConfigEntry) String() string {
	return fmt.Sprintf("NodeEntry{ID: %s, ClusterID: %s, Address: %s}\n", n.ID, n.ClusterID, n.Address)
}
