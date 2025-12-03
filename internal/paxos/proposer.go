package paxos

import (
	"context"

	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
	"github.com/mavleo96/2pc-mavleo96/internal/logger"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// Proposer structure handles proposer logic for leader node
type Proposer struct {
	id       string
	stateLog *statelog.StateLog
	config   *PaxosConfig
	peers    models.NodeMap

	// Components
	logger       *logger.Logger
	checkpointer *CheckpointManager
	phaseManager *PhaseManager
	executor     interfaces.ExecutorInterface

	// Server context
	serverCtx context.Context

	// Function pointers
	sendGetCheckpointRequest func(sequenceNum int64) (*paxospb.Checkpoint, error)
}

// SetServerCtx sets the server context
func (p *Proposer) SetServerCtx(ctx context.Context) {
	p.serverCtx = ctx
}

// Reset resets the proposer
func (p *Proposer) Reset() {
	log.Infof("[Proposer] Reset")
}

// CreateProposer creates a new proposer
func CreateProposer(id string, stateLog *statelog.StateLog, config *PaxosConfig, peers models.NodeMap, phaseManager *PhaseManager, checkpointer *CheckpointManager, logger *logger.Logger, executor interfaces.ExecutorInterface) *Proposer {
	return &Proposer{
		id:           id,
		stateLog:     stateLog,
		config:       config,
		peers:        peers,
		logger:       logger,
		checkpointer: checkpointer,
		phaseManager: phaseManager,
		executor:     executor,
	}
}
