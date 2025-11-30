package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	log "github.com/sirupsen/logrus"
)

// Acceptor structure handles acceptor logic for backup node
type Acceptor struct {
	id     string
	state  *ServerState
	config *ServerConfig
	peers  map[string]*models.Node

	// Components
	phaseManager *PhaseManager
	checkpointer *CheckpointManager

	// Channels
	executionTriggerCh chan<- ExecuteRequest
}

// Reset resets the acceptor
func (a *Acceptor) Reset() {
	log.Infof("[Acceptor] Reset")
}

// CreateAcceptor creates a new acceptor
func CreateAcceptor(id string, state *ServerState, config *ServerConfig, peers map[string]*models.Node, phaseManager *PhaseManager, checkpointer *CheckpointManager, executionTriggerCh chan<- ExecuteRequest) *Acceptor {
	return &Acceptor{
		id:                 id,
		state:              state,
		config:             config,
		peers:              peers,
		phaseManager:       phaseManager,
		checkpointer:       checkpointer,
		executionTriggerCh: executionTriggerCh,
	}
}
