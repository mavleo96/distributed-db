package models

import (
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
