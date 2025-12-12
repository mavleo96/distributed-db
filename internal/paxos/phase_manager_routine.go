package paxos

import (
	"context"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	log "github.com/sirupsen/logrus"
)

// PhaseTimeoutRoutine is the timeout routine for the phase manager
func (pm *PhaseManager) PhaseTimeoutRoutine(ctx context.Context) {
prepareLoop:
	for {
		log.Infof("[PhaseTimeoutRoutine] Prepare loop is waiting for messages at %d", time.Now().UnixMilli())
		select {
		// Server context cancelled
		case <-ctx.Done():
			log.Warnf("[PhaseTimeoutRoutine] Server context cancelled; stopping phase timeout routine")
			return

		// Receive Prepare Messages
		case prepareMessageEntry := <-pm.sendPrepareMessageCh:
			// Add prepare message to log
			pm.AddPrepareMessageToLog(prepareMessageEntry)
			log.Infof("[PhaseTimeoutRoutine] Added prepare message to log: %s", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))

			// If the new prepare message if from current leader, cancel timer context
			if prepareMessageEntry.PrepareMessage.B.NodeID == pm.GetLeader() {
				switch utils.CompareBallotNumbers(prepareMessageEntry.PrepareMessage.B, pm.GetBallotNumber()) {
				case 1:
					pm.CancelTimerCtx()
					log.Infof("[PhaseTimeoutRoutine] Canceled timer context for new prepare message from current leader with higher ballot number")
				case 0:
					log.Infof("[PhaseTimeoutRoutine] New prepare message from current leader has same ballot number; continuing prepare loop")
					continue prepareLoop
				case -1:
					log.Infof("[PhaseTimeoutRoutine] Older prepare message from current leader; continuing prepare loop")
					continue prepareLoop
				}
			}

			// Check if timer has expired
			select {
			case <-pm.GetTimerCtx().Done():
				log.Warnf("[PhaseTimeoutRoutine] Timer already expired; initiating prepare queue handler on prepare message entry %s", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))
				pm.PrepareQueueHandler(time.Now())
			default:
				log.Infof("[PhaseTimeoutRoutine] Timer not expired; continuing prepare loop")
				continue prepareLoop
			}

		// Receive Initiate Election Channel
		case initiateElectionRequest := <-pm.initiateElectionCh:
			log.Infof("[PhaseTimeoutRoutine] Initiate election channel received; initiating leader election handler")

			select {
			case <-pm.GetTimerCtx().Done():
				promised, elected := pm.leaderElectionHandler(initiateElectionRequest.ExpiredTime)
				initiateElectionRequest.SignalCh <- promised || elected
				close(initiateElectionRequest.SignalCh)
			default:
				log.Infof("[PhaseTimeoutRoutine] Timer not expired; continuing prepare loop")
				initiateElectionRequest.SignalCh <- true
				close(initiateElectionRequest.SignalCh)
				continue prepareLoop
			}

		// Receive Timer Expired
		case expiredTime := <-pm.Timer.TimeoutCh:
			log.Infof("[PhaseTimeoutRoutine] Timer expired at %d", expiredTime.UnixMilli())
			pm.CancelTimerCtx()
			pm.CancelProposerCtx()

			// Handle election
			pm.leaderElectionHandler(expiredTime)
		}
	}
}

// leaderElectionHandler is the handler for the leader election; return bool1: promised someone; bool2: elected new leader
func (pm *PhaseManager) leaderElectionHandler(expiredTime time.Time) (bool, bool) {
	// Get current ballot number
	currentballotnumber := pm.GetBallotNumber()
	log.Infof("[PhaseTimeoutRoutine] Current ballot number: %s has expired at %d", utils.LoggingString(currentballotnumber), expiredTime.UnixMilli())

	// Reset leader
	pm.ResetLeader()
	log.Infof("[PhaseTimeoutRoutine] Reset leader of ballot number: %s", utils.LoggingString(currentballotnumber))

	// Handle the prepare message log
	promised, highestBallotNumber, _ := pm.PrepareQueueHandler(expiredTime)
	if promised {
		log.Infof("[PhaseTimeoutRoutine] Promised ballot number %s; continuing prepare loop", utils.LoggingString(highestBallotNumber))
		return true, false
	}

	log.Infof("[PhaseTimeoutRoutine] Not promised; initiating prepare handler")

	// If not promised, initiate prepare handler
	newBallotNumber := &cpb.BallotNumber{N: highestBallotNumber.N + 1, NodeID: pm.id}

	// Update state
	pm.SetBallotNumber(newBallotNumber)
	pm.ResetTimerCtx()

	elected := pm.InitiatePrepareHandler(newBallotNumber)
	return false, elected
}
