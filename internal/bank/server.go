package bank

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/logger"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	"github.com/mavleo96/2pc-mavleo96/internal/twopc"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// BankServer is the server for the bank node
type BankServer struct {
	*models.Node
	shardMap map[string][]int64
	bankDB   *database.Database
	config   *BankConfig
	peers    models.NodeMap

	// Logger
	logger *logger.Logger

	// Sub-servers
	PaxosServer *paxos.PaxosServer
	TwoPCServer *twopc.TwoPCServer

	// Wait group for the server
	wg        sync.WaitGroup
	serverCtx context.Context

	// UnimplementedBankNodeServer is the server interface for the BankNode service
	bankpb.UnimplementedBankNodeServer
}

// SetServerCtx sets the server context
func (s *BankServer) SetServerCtx(ctx context.Context) {
	s.serverCtx = ctx
}

// Start starts the bank server
func (s *BankServer) Start(ctx context.Context) {
	s.SetServerCtx(ctx)
	s.wg.Go(func() { s.PaxosServer.Start(ctx) })
	s.wg.Go(func() { s.TwoPCServer.Start(ctx) })
	s.wg.Wait()
}

// Reset resets the bank server
func (s *BankServer) Reset(initBalance int64) {
	s.PaxosServer.Reset(initBalance)
	s.TwoPCServer.Reset()
}

// NewBankServer creates a new bank server
func NewBankServer(selfNode *models.Node, clusterMap models.ClusterNodeMap, shardMap map[string][]int64, bankDB *database.Database) *BankServer {
	peerNodes := make(models.NodeMap)
	for id, node := range clusterMap[selfNode.ClusterID] {
		if id != selfNode.ID {
			peerNodes[id] = node
		}
	}
	peerClusters := make(models.ClusterNodeMap)
	for id, node := range clusterMap {
		if id != selfNode.ClusterID {
			peerClusters[id] = node
		}
	}

	config := CreateBankConfig()
	loggerInstance := logger.CreateLogger()

	paxosServer := paxos.CreatePaxosServer(selfNode, peerNodes, config, bankDB, loggerInstance)
	twoPCServer := twopc.CreateTwoPCServer(selfNode, peerClusters, config, paxosServer)

	return &BankServer{
		Node:        selfNode,
		config:      config,
		peers:       peerNodes,
		logger:      loggerInstance,
		shardMap:    shardMap,
		bankDB:      bankDB,
		PaxosServer: paxosServer,
		TwoPCServer: twoPCServer,
		wg:          sync.WaitGroup{},
	}
}
