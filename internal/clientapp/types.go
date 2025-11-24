package clientapp

import (
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/pb"
)

// TestSet represents a test set with a set number, transactions, live nodes, byzantine nodes, and attacks
type TestSet struct {
	SetNumber         int64
	TransactionsLists []*[]*pb.Transaction
	Overrides         []Override
	Live              []*models.Node
}

// Override represents an override for a node
type Override struct {
	Node         *models.Node
	OverrideType string
}
