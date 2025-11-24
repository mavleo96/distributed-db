package bank

import (
	"context"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

type BankServer struct {
	*models.Node
	*paxos.PaxosServer
	clusterPeerNodes map[string]*models.Node
	bankDB           *database.Database
	bankpb.UnimplementedBankNodeServer
}

func (s *BankServer) Start(ctx context.Context) {
}

func NewBankServer(selfNode *models.Node, clusterPeerNodes map[string]*models.Node, bankDB *database.Database) *BankServer {
	return &BankServer{
		Node:             selfNode,
		clusterPeerNodes: clusterPeerNodes,
		bankDB:           bankDB,
	}
}
