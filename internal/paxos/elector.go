package paxos

import (
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// LeaderElector structure handles leader election logic
type LeaderElector struct {
	id                string
	state             *ServerState
	config            *ServerConfig
	peers             map[string]*models.Node
	prepareMessageLog *PrepareMessageLog

	// Components
	timer        *SafeTimer
	proposer     *Proposer
	checkpointer *CheckpointManager
	logger       *Logger
}

// Reset resets the leader elector
func (e *LeaderElector) Reset() {
	e.prepareMessageLog = CreatePrepareMessageLog(len(e.peers) + 1)
}

// CreateLeaderElector creates a new leader elector
func CreateLeaderElector(id string, state *ServerState, config *ServerConfig, peers map[string]*models.Node, timer *SafeTimer, proposer *Proposer, checkpointer *CheckpointManager, logger *Logger) *LeaderElector {
	prepareMessageLog := CreatePrepareMessageLog(len(peers) + 1)
	return &LeaderElector{
		id:                id,
		state:             state,
		config:            config,
		peers:             peers,
		prepareMessageLog: prepareMessageLog,
		timer:             timer,
		proposer:          proposer,
		checkpointer:      checkpointer,
		logger:            logger,
	}
}

// ---------------------------------------------------------- //

// PrepareMessageLog structure handles the prepare message log
type PrepareMessageLog struct {
	mutex  sync.Mutex
	msgLog map[time.Time]*paxospb.PrepareMessage
	chLog  map[time.Time]chan bool
}

// AddPrepareMessage adds a prepare message to the log
func (pl *PrepareMessageLog) AddPrepareMessage(prepareMessage *paxospb.PrepareMessage, responseChannel chan bool) {
	pl.mutex.Lock()
	defer pl.mutex.Unlock()
	timestamp := time.Now()
	pl.msgLog[timestamp] = prepareMessage
	pl.chLog[timestamp] = responseChannel
}

// DeletePrepareMessage deletes a prepare message from the log
func (pl *PrepareMessageLog) DeletePrepareMessage(timestamp time.Time) {
	pl.mutex.Lock()
	defer pl.mutex.Unlock()
	close(pl.chLog[timestamp])
	delete(pl.msgLog, timestamp)
	delete(pl.chLog, timestamp)
}

// GetChannel gets the response channel for a prepare message
func (pl *PrepareMessageLog) GetChannel(timestamp time.Time) chan bool {
	pl.mutex.Lock()
	defer pl.mutex.Unlock()
	return pl.chLog[timestamp]
}

// GetLogKeys gets the keys of the prepare message log
func (pl *PrepareMessageLog) GetLogKeys() []time.Time {
	pl.mutex.Lock()
	defer pl.mutex.Unlock()
	return utils.Keys(pl.msgLog)
}

// CreatePrepareMessageLog creates a new prepare message log
func CreatePrepareMessageLog(size int) *PrepareMessageLog {
	return &PrepareMessageLog{
		mutex:  sync.Mutex{},
		msgLog: make(map[time.Time]*paxospb.PrepareMessage, size),
		chLog:  make(map[time.Time]chan bool, size),
	}
}
