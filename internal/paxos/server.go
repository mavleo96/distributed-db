package paxos

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	"github.com/mavleo96/2pc-mavleo96/internal/timer"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// PaxosServer represents the Paxos server node
type PaxosServer struct {
	*models.Node
	config     *PaxosConfig
	stateLog   *statelog.StateLog
	dedupTable *statelog.DedupTable

	// Paxos peers
	peers map[string]*models.Node

	// Component Managers
	proposer     *Proposer
	acceptor     *Acceptor
	executor     *executor.Executor
	logger       *Logger
	checkpointer *CheckpointManager
	phaseManager *PhaseManager

	// Wait group for the server
	wg sync.WaitGroup

	// UnimplementedPaxosNodeServer is the server interface for the PaxosNode service
	paxospb.UnimplementedPaxosNodeServer
}

// Start starts the paxos server
func (s *PaxosServer) Start(ctx context.Context) {
	s.wg.Go(func() { s.executor.ExecuteRouter(ctx) })
	s.wg.Go(func() { s.phaseManager.PhaseTimeoutRoutine(ctx) })

	s.wg.Wait()
}

// CreatePaxosServer creates a new PaxosServer instance
func CreatePaxosServer(selfNode *models.Node, peerNodes map[string]*models.Node, bankDB *database.Database) *PaxosServer {

	paxosConfig := CreatePaxosConfig(int64(len(peerNodes)+1), K)
	stateLog := statelog.CreateStateLog(selfNode.ID)
	dedupTable := statelog.CreateDedupTable()

	paxosTimer := timer.CreateSimpleTimer(minBackupTimeout, maxBackupTimeout)

	logger := CreateLogger()
	phaseManager := CreatePhaseManager(selfNode.ID, paxosTimer, stateLog)
	executorInstance := executor.CreateExecutor(stateLog, dedupTable, K, bankDB)
	checkpointer := CreateCheckpointManager(selfNode.ID, stateLog, paxosConfig, peerNodes, executorInstance, logger)
	proposer := CreateProposer(selfNode.ID, stateLog, paxosConfig, peerNodes, phaseManager, checkpointer, logger, executorInstance)
	acceptor := CreateAcceptor(selfNode.ID, stateLog, paxosConfig, peerNodes, phaseManager, checkpointer, executorInstance)

	server := PaxosServer{
		Node:         selfNode,
		config:       paxosConfig,
		stateLog:     stateLog,
		dedupTable:   dedupTable,
		peers:        peerNodes,
		proposer:     proposer,
		acceptor:     acceptor,
		executor:     executorInstance,
		checkpointer: checkpointer,
		logger:       logger,
		phaseManager: phaseManager,
		wg:           sync.WaitGroup{},
	}

	phaseManager.initiatePrepareHandler = proposer.InitiatePrepareHandler
	proposer.sendGetCheckpointRequest = server.SendGetCheckpointRequest

	return &server
}
