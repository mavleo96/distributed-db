package paxos

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	"github.com/mavleo96/2pc-mavleo96/internal/timer"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	pb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// PaxosServer represents the Paxos server node
type PaxosServer struct {
	id         string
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

// Methods to expose to bank server

func (s *PaxosServer) GetProposerCtx() context.Context {
	return s.phaseManager.GetProposerCtx()
}

func (s *PaxosServer) GetTimerCtx() context.Context {
	return s.phaseManager.GetTimerCtx()
}

func (s *PaxosServer) GetInitiateElectionCh() chan<- InitiateElectionRequest {
	return s.phaseManager.GetInitiateElectionCh()
}

func (s *PaxosServer) GetDedupTable() *statelog.DedupTable {
	return s.dedupTable
}

func (s *PaxosServer) GetStateLog() *statelog.StateLog {
	return s.stateLog
}

func (s *PaxosServer) GetTimer() *timer.SimpleTimer {
	return s.phaseManager.Timer
}

func (s *PaxosServer) HandleTransactionRequest(req *bankpb.TransactionRequest) error {
	return s.proposer.HandleTransactionRequest(req)
}

func (s *PaxosServer) IsLeader() bool {
	return s.phaseManager.IsLeader()
}

func (s *PaxosServer) GetBallotNumber() *pb.BallotNumber {
	return s.phaseManager.GetBallotNumber()
}

// Builder method

// CreatePaxosServer creates a new PaxosServer instance
func CreatePaxosServer(id string, peerNodes map[string]*models.Node, bankDB *database.Database) *PaxosServer {

	paxosConfig := CreatePaxosConfig(int64(len(peerNodes)+1), K)
	stateLog := statelog.CreateStateLog(id)
	dedupTable := statelog.CreateDedupTable()

	paxosTimer := timer.CreateSimpleTimer(minBackupTimeout, maxBackupTimeout)

	logger := CreateLogger()
	phaseManager := CreatePhaseManager(id, paxosTimer, stateLog)
	executorInstance := executor.CreateExecutor(stateLog, dedupTable, K, bankDB)
	checkpointer := CreateCheckpointManager(id, stateLog, paxosConfig, peerNodes, executorInstance, logger)
	proposer := CreateProposer(id, stateLog, paxosConfig, peerNodes, phaseManager, checkpointer, logger, executorInstance)
	acceptor := CreateAcceptor(id, stateLog, paxosConfig, peerNodes, phaseManager, checkpointer, executorInstance)

	server := PaxosServer{
		id:           id,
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
