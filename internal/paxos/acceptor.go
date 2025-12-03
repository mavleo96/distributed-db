package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	log "github.com/sirupsen/logrus"
)

// Acceptor structure handles acceptor logic for backup node
type Acceptor struct {
	id       string
	stateLog *statelog.StateLog
	config   *PaxosConfig

	// Components
	phaseManager *PhaseManager
	checkpointer *CheckpointManager
	executor     interfaces.ExecutorInterface
}

// Reset resets the acceptor
func (a *Acceptor) Reset() {
	log.Infof("[Acceptor] Reset")
}

// CreateAcceptor creates a new acceptor
func CreateAcceptor(id string, stateLog *statelog.StateLog, config *PaxosConfig, phaseManager *PhaseManager, checkpointer *CheckpointManager, executor interfaces.ExecutorInterface) *Acceptor {
	return &Acceptor{
		id:           id,
		stateLog:     stateLog,
		config:       config,
		phaseManager: phaseManager,
		checkpointer: checkpointer,
		executor:     executor,
	}
}
