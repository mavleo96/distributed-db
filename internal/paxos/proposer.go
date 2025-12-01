package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// Proposer structure handles proposer logic for leader node
type Proposer struct {
	id       string
	StateLog *statelog.StateLog
	config   *PaxosConfig
	peers    map[string]*models.Node

	// Components
	logger       *Logger
	checkpointer *CheckpointManager
	phaseManager *PhaseManager
	executor     ExecutorInterface

	// Function pointers
	sendGetCheckpointRequest func(sequenceNum int64) (*paxospb.Checkpoint, error)
}

// Reset resets the proposer
func (p *Proposer) Reset() {
	log.Infof("[Proposer] Reset")
}

// CreateProposer creates a new proposer
func CreateProposer(id string, stateLog *statelog.StateLog, config *PaxosConfig, peers map[string]*models.Node, phaseManager *PhaseManager, checkpointer *CheckpointManager, logger *Logger, executor ExecutorInterface) *Proposer {
	return &Proposer{
		id:           id,
		StateLog:     stateLog,
		config:       config,
		peers:        peers,
		logger:       logger,
		checkpointer: checkpointer,
		phaseManager: phaseManager,
		executor:     executor,
	}
}
