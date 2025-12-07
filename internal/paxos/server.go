package paxos

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
	"github.com/mavleo96/2pc-mavleo96/internal/logger"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	"github.com/mavleo96/2pc-mavleo96/internal/timer"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// PaxosServer represents the Paxos server node
type PaxosServer struct {
	id         string
	config     *PaxosConfig
	stateLog   *statelog.StateLog
	dedupTable *statelog.DedupTable

	// Paxos peers
	peers models.NodeMap

	// Component Managers
	proposer     *Proposer
	acceptor     *Acceptor
	executor     interfaces.ExecutorInterface
	logger       *logger.Logger
	checkpointer *CheckpointManager
	phaseManager *PhaseManager

	// Wait group for the server
	wg        sync.WaitGroup
	serverCtx context.Context

	// UnimplementedPaxosNodeServer is the server interface for the PaxosNode service
	paxospb.UnimplementedPaxosNodeServer
}

// SetServerCtx sets the server context
func (s *PaxosServer) SetServerCtx(ctx context.Context) {
	s.serverCtx = ctx
}

// Start starts the paxos server
func (s *PaxosServer) Start(ctx context.Context) {
	s.SetServerCtx(ctx)
	s.proposer.SetServerCtx(ctx)
	s.wg.Go(func() { s.executor.ExecuteRouter(ctx) })
	s.wg.Go(func() { s.phaseManager.PhaseTimeoutRoutine(ctx) })

	s.wg.Wait()
}

// Methods to expose to bank server

func (s *PaxosServer) GetProposerCtx() context.Context {
	return s.phaseManager.GetProposerCtx()
}

func (s *PaxosServer) CancelProposerCtx() {
	s.phaseManager.CancelProposerCtx()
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

func (s *PaxosServer) HandleTransactionRequest(req *bankpb.TransactionRequest, phase paxospb.PhaseType) error {
	return s.proposer.HandleTransactionRequest(req, phase)
}

func (s *PaxosServer) IsLeader() bool {
	return s.phaseManager.IsLeader()
}

func (s *PaxosServer) GetBallotNumber() *cpb.BallotNumber {
	return s.phaseManager.GetBallotNumber()
}

func (s *PaxosServer) GetExecutor() interfaces.ExecutorInterface {
	return s.executor
}

// Builder and Reset methods

// Reset resets the paxos server
func (s *PaxosServer) Reset(initBalance int64) {
	s.stateLog.Reset()
	s.dedupTable.Reset()
	s.acceptor.Reset()
	s.proposer.Reset()
	s.phaseManager.Reset()
	s.executor.Reset(initBalance)
	s.checkpointer.Reset()
	s.logger.Reset()
}

// CreatePaxosServer creates a new PaxosServer instance
// Args: self, peerNodes (not self), bankDB
func CreatePaxosServer(selfNode *models.Node, peerNodes models.NodeMap, parentConfig interfaces.ConfigInterface, bankDB *database.Database, loggerInstance *logger.Logger) *PaxosServer {

	paxosConfig := CreatePaxosConfig(parentConfig, int64(len(peerNodes)+1), K)
	stateLog := statelog.CreateStateLog(selfNode.ID)
	dedupTable := statelog.CreateDedupTable()

	paxosTimer := timer.CreateSimpleTimer(minBackupTimeout, maxBackupTimeout)

	executorInstance := executor.CreateExecutor(stateLog, dedupTable, K, bankDB)
	checkpointer := CreateCheckpointManager(selfNode.ID, stateLog, paxosConfig, executorInstance, loggerInstance)
	phaseManager := CreatePhaseManager(selfNode.ID, paxosTimer, stateLog, paxosConfig, checkpointer)
	proposer := CreateProposer(selfNode.ID, stateLog, paxosConfig, peerNodes, phaseManager, checkpointer, loggerInstance, executorInstance)
	acceptor := CreateAcceptor(selfNode.ID, stateLog, paxosConfig, phaseManager, checkpointer, executorInstance)

	server := PaxosServer{
		id:           selfNode.ID,
		config:       paxosConfig,
		stateLog:     stateLog,
		dedupTable:   dedupTable,
		peers:        peerNodes,
		proposer:     proposer,
		acceptor:     acceptor,
		executor:     executorInstance,
		checkpointer: checkpointer,
		logger:       loggerInstance,
		phaseManager: phaseManager,
		wg:           sync.WaitGroup{},
	}

	phaseManager.sendPrepareMessage = proposer.SendPrepareMessage
	phaseManager.runNewViewPhase = proposer.RunNewViewPhase
	proposer.sendGetCheckpointRequest = server.SendGetCheckpointRequest
	checkpointer.sendGetCheckpointRequest = server.SendGetCheckpointRequest

	return &server
}
