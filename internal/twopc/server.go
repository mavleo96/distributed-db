package twopc

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
)

type TwoPCServer struct {
	id                 string
	clusterID          string
	config             *TwoPCConfig
	peerClusterTracker *PeerClusterTracker

	// Sub-servers
	paxosServer *paxos.PaxosServer

	// Wait group for the server
	wg        sync.WaitGroup
	serverCtx context.Context

	// UnimplementedTwoPcNodeServer is the server interface for the TwoPcNode service
	twopcpb.UnimplementedTwoPCNodeServer
}

// SetServerCtx sets the server context
func (s *TwoPCServer) SetServerCtx(ctx context.Context) {
	s.serverCtx = ctx
}

// Start starts the two pc server
func (s *TwoPCServer) Start(ctx context.Context) {
	s.SetServerCtx(ctx)
	s.wg.Wait()
}

// Builder and Reset methods

// Reset resets the two pc server
func (s *TwoPCServer) Reset() {
	s.peerClusterTracker.Reset()
}

// CreateTwoPCServer creates a new TwoPCServer instance
func CreateTwoPCServer(selfNode *models.Node, clusterMap models.ClusterNodeMap, parentConfig interfaces.ConfigInterface, paxosServer *paxos.PaxosServer) *TwoPCServer {
	config := CreateTwoPCConfig(parentConfig)
	peerClusterTracker := CreatePeerClusterTracker(clusterMap)

	server := TwoPCServer{
		id:                 selfNode.ID,
		clusterID:          selfNode.ClusterID,
		config:             config,
		peerClusterTracker: peerClusterTracker,
		paxosServer:        paxosServer,
		wg:                 sync.WaitGroup{},
	}
	return &server
}
