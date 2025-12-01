package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	log "github.com/sirupsen/logrus"
)

// Acceptor structure handles acceptor logic for backup node
type Acceptor struct {
	id       string
	StateLog *statelog.StateLog
	config   *PaxosConfig
	peers    map[string]*models.Node

	// Components
	phaseManager *PhaseManager
	checkpointer *CheckpointManager
	executor     ExecutorInterface
}

// Reset resets the acceptor
func (a *Acceptor) Reset() {
	log.Infof("[Acceptor] Reset")
}

// CreateAcceptor creates a new acceptor
func CreateAcceptor(id string, stateLog *statelog.StateLog, config *PaxosConfig, peers map[string]*models.Node, phaseManager *PhaseManager, checkpointer *CheckpointManager, executor ExecutorInterface) *Acceptor {
	return &Acceptor{
		id:           id,
		StateLog:     stateLog,
		config:       config,
		peers:        peers,
		phaseManager: phaseManager,
		checkpointer: checkpointer,
		executor:     executor,
	}
}
