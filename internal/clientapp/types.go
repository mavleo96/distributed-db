package clientapp

import (
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// TestSet represents a test set with a set number, transactions, live nodes, byzantine nodes, and attacks
type TestSet struct {
	SetNumber         int64
	TransactionsLists [][]*bankpb.Transaction
	Overrides         []Override
	Live              []string
}

// Override represents an override for a node
type Override struct {
	TargetNodeID    string
	TargetClusterID string
	OverrideType    string
}
