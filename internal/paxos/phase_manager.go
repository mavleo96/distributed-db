package paxos

import (
	"context"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/statelog"
	"github.com/mavleo96/2pc-mavleo96/internal/timer"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// PhaseManager is the manager for the phases of the paxos algorithm
type PhaseManager struct {
	mutex  sync.RWMutex
	id     string
	config *PaxosConfig

	// Leader state
	b      *cpb.BallotNumber
	leader string

	// Components
	Timer        *timer.SimpleTimer
	stateLog     *statelog.StateLog
	checkpointer *CheckpointManager

	// Timer context
	// Note: this context is owned by phase manager and not the timer
	// because we have have to stop/reset the timer without cancelling the context
	// Ex: When we recieve we a request with higher ballot is handled by acceptor module
	timerCtx    context.Context
	timerCancel context.CancelFunc

	// When a higher ballot number is received and if proposer, we need to stop proposer handlers without timing out
	// Because timing out triggers prepare handlers
	proposerCtx    context.Context
	proposerCancel context.CancelFunc

	// Prepare message log and channels
	prepareMessageLog    []*PrepareMessageEntry
	sendPrepareMessageCh chan *PrepareMessageEntry
	initiateElectionCh   chan InitiateElectionRequest

	// Function pointers
	sendPrepareMessage func(prepareMessage *paxospb.PrepareMessage, responseCh chan<- *paxospb.AckMessage)
	runNewViewPhase    func(ballotNumber *cpb.BallotNumber, checkpointSequenceNum int64, acceptMessages []*paxospb.AcceptMessage)
}

// InitiateElectionRequest is the request to initiate election
type InitiateElectionRequest struct {
	ExpiredTime time.Time
	SignalCh    chan<- bool
}

// PrepareMessageEntry is the entry for a prepare message
type PrepareMessageEntry struct {
	PrepareMessage *paxospb.PrepareMessage
	ResponseCh     chan bool
	Timestamp      time.Time
}

// GetSendPrepareMessageCh returns the channel to send prepare messages to the phase manager
func (pm *PhaseManager) GetSendPrepareMessageCh() chan<- *PrepareMessageEntry {
	return pm.sendPrepareMessageCh
}

// GetInitiateElectionCh returns the channel to initiate election
func (pm *PhaseManager) GetInitiateElectionCh() chan<- InitiateElectionRequest {
	return pm.initiateElectionCh
}

// GetTimerCtx returns the context of the timer
func (pm *PhaseManager) GetTimerCtx() context.Context {
	return pm.timerCtx
}

// CancelTimerCtx cancels the context of the timer
func (pm *PhaseManager) CancelTimerCtx() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.timerCancel()
}

// ResetTimerCtx resets the timer context
func (pm *PhaseManager) ResetTimerCtx() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.timerCtx, pm.timerCancel = context.WithCancel(context.Background())
}

// GetProposerCtx returns the context of the proposer
func (pm *PhaseManager) GetProposerCtx() context.Context {
	return pm.proposerCtx
}

// CancelProposerCtx cancels the context of the proposer
func (pm *PhaseManager) CancelProposerCtx() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.proposerCancel()
}

// ResetProposerCtx resets the context of the proposer
func (pm *PhaseManager) ResetProposerCtx() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.proposerCtx, pm.proposerCancel = context.WithCancel(context.Background())
}

// GetLeader returns the leader of the paxos server
func (pm *PhaseManager) GetLeader() string {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()
	return pm.leader
}

// SetLeader sets the leader of the paxos server
func (pm *PhaseManager) SetLeader(leader string) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.leader = leader
}

// ResetLeader resets the leader of the paxos server
func (pm *PhaseManager) ResetLeader() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.leader = ""
}

// IsLeader checks if the server is the leader
func (pm *PhaseManager) IsLeader() bool {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()
	return pm.leader == pm.id
}

// GetBallotNumber returns the current ballot number
func (pm *PhaseManager) GetBallotNumber() *cpb.BallotNumber {
	pm.mutex.RLock()
	defer pm.mutex.RUnlock()
	return pm.b
}

// SetBallotNumber sets the current ballot number
func (pm *PhaseManager) SetBallotNumber(b *cpb.BallotNumber) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.b = b
}

// AddPrepareMessageToLog adds a prepare message to the log
func (pm *PhaseManager) AddPrepareMessageToLog(prepareMessageEntry *PrepareMessageEntry) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	pm.prepareMessageLog = append(pm.prepareMessageLog, prepareMessageEntry)
}

// GetPrepareMessageLog returns the prepare message log
func (pm *PhaseManager) GetPrepareMessageLog() []*PrepareMessageEntry {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	return pm.prepareMessageLog
}

// GetHighestValidPrepareMessageInLog gets the highest valid prepare message in the log
func (pm *PhaseManager) GetHighestValidPrepareMessageInLog(expiryTime time.Time) (*cpb.BallotNumber, bool) {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	highestBallotNumber := pm.b
	valid := false
	for _, prepareMessageEntry := range pm.prepareMessageLog {
		// Check if ballot number is higher than the highest ballot number in the log
		if utils.CompareBallotNumbers(prepareMessageEntry.PrepareMessage.B, highestBallotNumber) == 1 {
			highestBallotNumber = prepareMessageEntry.PrepareMessage.B
			valid = true
			// Check if prepare message is expired
			if expiryTime.Sub(prepareMessageEntry.Timestamp) > prepareTimeout {
				log.Infof("[GetHighestValidPrepareMessageInLog] Prepare message is expired; invalidating prepare message: %s; received %d ms ago", utils.LoggingString(prepareMessageEntry.PrepareMessage.B), expiryTime.Sub(prepareMessageEntry.Timestamp).Milliseconds())
				valid = false
			}
		}
	}
	return highestBallotNumber, valid
}

// Reset resets the phase manager
func (pm *PhaseManager) Reset() {
	pm.mutex.Lock()
	defer pm.mutex.Unlock()
	var newLeader string
	switch pm.id {
	case "n1", "n2", "n3":
		newLeader = "n1"
	case "n4", "n5", "n6":
		newLeader = "n4"
	case "n7", "n8", "n9":
		newLeader = "n7"
	}
	pm.b = &cpb.BallotNumber{N: 1, NodeID: newLeader}
	pm.leader = newLeader
	pm.prepareMessageLog = make([]*PrepareMessageEntry, 0)
	// // Drain channel
	// for len(pm.sendPrepareMessageCh) > 0 {
	// 	<-pm.sendPrepareMessageCh
	// }
	// pm.sendPrepareMessageCh = make(chan *PrepareMessageEntry, 10)
	pm.Timer.StopIfRunning()
	pm.timerCtx, pm.timerCancel = context.WithCancel(context.Background())
	pm.proposerCtx, pm.proposerCancel = context.WithCancel(context.Background())
	// pm.timerCancel()

	if newLeader != pm.leader {
		pm.proposerCancel()
	}
}

// CreatePhaseManager creates a new phase manager instance
func CreatePhaseManager(id string, timer *timer.SimpleTimer, stateLog *statelog.StateLog, config *PaxosConfig, checkpointer *CheckpointManager) *PhaseManager {
	// The phase manager is created in expired state; the node that receives first transaction initiates the election
	var leader string
	switch id {
	case "n1", "n2", "n3":
		leader = "n1"
	case "n4", "n5", "n6":
		leader = "n4"
	case "n7", "n8", "n9":
		leader = "n7"
	default:
		leader = ""
	}
	pm := &PhaseManager{
		mutex:                sync.RWMutex{},
		id:                   id,
		config:               config,
		b:                    &cpb.BallotNumber{N: 1, NodeID: leader},
		leader:               leader,
		Timer:                timer,
		stateLog:             stateLog,
		checkpointer:         checkpointer,
		prepareMessageLog:    make([]*PrepareMessageEntry, 0),
		sendPrepareMessageCh: make(chan *PrepareMessageEntry, 10),
		initiateElectionCh:   make(chan InitiateElectionRequest, 10),
	}
	pm.ResetTimerCtx()
	pm.ResetProposerCtx()
	// pm.CancelTimerCtx()
	if id != leader {
		pm.CancelProposerCtx()
	}
	return pm
}
