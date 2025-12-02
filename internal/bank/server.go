package bank

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// BankServer is the server for the bank node
type BankServer struct {
	*models.Node
	clusterPeerNodes map[string]*models.Node
	bankDB           *database.Database
	config           *BankConfig

	// Paxos server instance
	PaxosServer *paxos.PaxosServer

	// Wait group for the server
	wg sync.WaitGroup

	// UnimplementedBankNodeServer is the server interface for the BankNode service
	bankpb.UnimplementedBankNodeServer
}

// Start starts the bank server
func (s *BankServer) Start(ctx context.Context) {
	s.wg.Go(func() { s.PaxosServer.Start(ctx) })
	s.wg.Wait()
}

// NewBankServer creates a new bank server
func NewBankServer(selfNode *models.Node, clusterPeerNodes map[string]*models.Node, bankDB *database.Database) *BankServer {

	config := CreateBankConfig()

	paxosServer := paxos.CreatePaxosServer(selfNode.ID, clusterPeerNodes, bankDB)
	return &BankServer{
		Node:             selfNode,
		config:           config,
		clusterPeerNodes: clusterPeerNodes,
		bankDB:           bankDB,
		PaxosServer:      paxosServer,
		wg:               sync.WaitGroup{},
	}
}
