package appconfig

import "fmt"

// SystemConfig holds the configuration for the distributed system
type SystemConfig struct {
	Nodes       map[string]*NodeConfigEntry         `yaml:"nodes"`
	Accounts    map[string]*AccountRangeConfigEntry `yaml:"accounts"`
	DBDir       string                              `yaml:"db_dir"`
	InitBalance int64                               `yaml:"init_balance"`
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

// AccountRangeConfigEntry represents a account range in the config file
type AccountRangeConfigEntry struct {
	Start int64 `yaml:"start"`
	End   int64 `yaml:"end"`
}

func (c *AccountRangeConfigEntry) String() string {
	return fmt.Sprintf("AccountRange{Start: %d, End: %d}\n", c.Start, c.End)
}
