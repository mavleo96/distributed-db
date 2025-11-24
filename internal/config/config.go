package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config holds the configuration for the distributed system
type Config struct {
	Nodes       map[string]*NodeEntry    `yaml:"nodes"`
	Accounts    map[string]*AccountRange `yaml:"accounts"`
	DBDir       string                   `yaml:"db_dir"`
	InitBalance int64                    `yaml:"init_balance"`
}

// NodeEntry represents a node entry in the config file
type NodeEntry struct {
	ID        string `yaml:"id"`
	ClusterID string `yaml:"clusterid"`
	Address   string `yaml:"address"`
}

// AccountRange represents a account range in the config file
type AccountRange struct {
	Start int64 `yaml:"start"`
	End   int64 `yaml:"end"`
}

func (n *NodeEntry) String() string {
	return fmt.Sprintf("NodeEntry{ID: %s, ClusterID: %s, Address: %s}\n", n.ID, n.ClusterID, n.Address)
}

func (c *AccountRange) String() string {
	return fmt.Sprintf("AccountRange{Start: %d, End: %d}\n", c.Start, c.End)
}

// ParseConfig parses the config file and returns a Config struct
func ParseConfig(cfgPath string) (*Config, error) {
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return &Config{}, err
	}
	var cfg Config
	err = yaml.Unmarshal(data, &cfg)
	if err != nil {
		return &Config{}, err
	}

	return &cfg, nil
}
