package paxos

import (
	"errors"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// PrepareQueueHandler handles the prepare messages queued on timeout
func (pm *PhaseManager) PrepareQueueHandler(expiredTime time.Time) (bool, *cpb.BallotNumber, error) {
	// Get highest valid prepare message in log and if the message is valid
	highestBallotNumber, valid := pm.GetHighestValidPrepareMessageInLog(expiredTime)
	log.Infof("[PrepareQueueHandler] Highest valid prepare message in log: %s, valid: %t", utils.LoggingString(highestBallotNumber), valid)

	// Loop through prepare messages
	for _, prepareMessageEntry := range pm.GetPrepareMessageLog() {
		// If ballot number is not the same, respond false on channel
		if utils.CompareBallotNumbers(prepareMessageEntry.PrepareMessage.B, highestBallotNumber) != 0 {
			// Respond false on channel
			if prepareMessageEntry.ResponseCh != nil {
				log.Infof("[PrepareQueueHandler] Responding false on channel for ballot number %s since it is not the highest ballot number", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))
				prepareMessageEntry.ResponseCh <- false
				close(prepareMessageEntry.ResponseCh)
				prepareMessageEntry.ResponseCh = nil
			}
		} else if !valid {
			// If prepare message is expired, respond false on channel
			// Respond false on channel
			if prepareMessageEntry.ResponseCh != nil {
				log.Infof("[PrepareQueueHandler] Responding false on channel for ballot number %s since it is expired", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))
				prepareMessageEntry.ResponseCh <- false
				close(prepareMessageEntry.ResponseCh)
				prepareMessageEntry.ResponseCh = nil
			}
		} else {
			// If prepare message is valid then update state
			log.Infof("[PrepareQueueHandler] Updating state for ballot number %s", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))
			pm.SetBallotNumber(prepareMessageEntry.PrepareMessage.B)
			pm.SetLeader(prepareMessageEntry.PrepareMessage.B.NodeID)
			pm.ResetTimerCtx()
			pm.Timer.StartIfNotRunning()
			log.Infof("[PrepareQueueHandler] Started timer for ballot number %s", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))

			// Respond true on channel
			if prepareMessageEntry.ResponseCh != nil {
				log.Infof("[PrepareQueueHandler] Responding true on channel for ballot number %s since it is the highest ballot number", utils.LoggingString(prepareMessageEntry.PrepareMessage.B))
				prepareMessageEntry.ResponseCh <- true
				close(prepareMessageEntry.ResponseCh)
				prepareMessageEntry.ResponseCh = nil
			}
		}
	}

	return valid, highestBallotNumber, nil
}

// PrepareRequestHandler handles the prepare request; waits for response and returns ack message if accepted
func (pm *PhaseManager) PrepareRequestHandler(prepareMessage *paxospb.PrepareMessage) (*paxospb.AckMessage, error) {
	log.Infof("[PrepareRequestHandler] Received prepare request for ballot number %s", utils.LoggingString(prepareMessage.B))

	// Log the prepare request
	responseCh := make(chan bool, 1)
	prepareMessageEntry := &PrepareMessageEntry{
		PrepareMessage: prepareMessage,
		ResponseCh:     responseCh,
		Timestamp:      time.Now(),
	}
	pm.GetSendPrepareMessageCh() <- prepareMessageEntry

	// Note: server state is already updated in PrepareQueueHandler
	valid := <-responseCh
	if !valid {
		log.Warnf("[PrepareRequestHandler] Prepare request rejected for ballot number %s", utils.LoggingString(prepareMessage.B))
		return nil, errors.New("prepare request rejected for ballot number")
	}

	log.Infof("[PrepareRequestHandler] Promised ballot number %s", utils.LoggingString(pm.GetBallotNumber()))

	// Return ack message with accepted log
	acceptedLog := pm.stateLog.GetAcceptedLog()
	sequenceNum := pm.stateLog.GetLastCheckpointedSequenceNum()
	return &paxospb.AckMessage{
		B:           prepareMessage.B,
		SequenceNum: sequenceNum,
		AcceptLog:   acceptedLog,
	}, nil
}

// TODO: Improve design later
// InitiatePrepareHandler initiates the prepare phase
func (p *Proposer) InitiatePrepareHandler(ballotNumber *cpb.BallotNumber) bool {
	// Create prepare message
	prepareMessage := &paxospb.PrepareMessage{B: ballotNumber}

	// Multicast prepare message to all peers
	responseCh := make(chan *paxospb.AckMessage, len(p.peers))
	go p.SendPrepareMessage(prepareMessage, responseCh)

	// Wait for response and return true if all responses are true
	accepted := int64(1)
	// Create ack message entry
	ackMessageEntry := &paxospb.AckMessage{
		B:           ballotNumber,
		SequenceNum: p.stateLog.GetLastCheckpointedSequenceNum(),
		AcceptLog:   p.stateLog.GetAcceptedLog(),
	}
	ackMessages := make([]*paxospb.AckMessage, 0)
	ackMessages = append(ackMessages, ackMessageEntry)
collectLoop:
	for {
		select {
		case <-time.After(prepareTimeout):
			log.Warnf("[InitiatePrepareHandler] Timer context done for ballot number %s at %d", utils.LoggingString(ballotNumber), time.Now().UnixMilli())
			p.phaseManager.CancelTimerCtx()
			return false
		case ackMessage, ok := <-responseCh:
			if !ok {
				log.Warnf("[InitiatePrepareHandler] Response channel closed for ballot number %s", utils.LoggingString(ballotNumber))
				p.phaseManager.CancelTimerCtx()
				return false
			}
			ackMessages = append(ackMessages, ackMessage)
			accepted++
			if accepted >= p.config.F+1 {
				log.Infof("[InitiatePrepareHandler] Accepted quorum for ballot number %s", utils.LoggingString(ballotNumber))
				break collectLoop
			}
		}
	}

	// Aggregate ack messages
	checkpointSequenceNum, acceptMessages := aggregateAckMessages(ballotNumber, ackMessages)

	// Handle checkpoint
	if checkpointSequenceNum > p.stateLog.GetLastCheckpointedSequenceNum() {
		// Check if checkpoint is available
		checkpoint := p.executor.GetCheckpoint(checkpointSequenceNum)
		if checkpoint == nil {
			log.Warnf("[InitiatePrepareHandler] Checkpoint for sequence number %d is not available", checkpointSequenceNum)
			checkpoint, err := p.sendGetCheckpointRequest(checkpointSequenceNum)
			if err != nil {
				log.Warnf("[InitiatePrepareHandler] Failed to get checkpoint for sequence number %d: %v", checkpointSequenceNum, err)
				return false
			}
			p.executor.AddCheckpoint(checkpointSequenceNum, checkpoint.Snapshot)
		}
		signalCh := make(chan struct{}, 1)
		checkpointInstallRequest := executor.CheckpointInstallRequest{
			SequenceNum: checkpointSequenceNum,
			SignalCh:    signalCh,
		}
		p.executor.GetInstallCheckpointChannel() <- checkpointInstallRequest
		<-signalCh
		p.checkpointer.Purge(checkpointSequenceNum)
	}

	// Update state with new accept messages
	for _, acceptMessage := range acceptMessages {
		p.stateLog.CreateRecordIfNotExists(ballotNumber, acceptMessage.SequenceNum, acceptMessage.Message)
		p.stateLog.SetAccepted(acceptMessage.SequenceNum)
	}
	// Set leader and reset proposer contexts
	p.phaseManager.SetLeader(p.id)
	p.phaseManager.ResetProposerCtx()

	go p.RunNewViewPhase(ballotNumber, checkpointSequenceNum, acceptMessages)
	log.Infof("[InitiatePrepareHandler] New leader with promised ballot number %s at %d", utils.LoggingString(ballotNumber), time.Now().UnixMilli())
	return true
}

// HandleBallotNumber validates and updates the ballot number when a higher ballot is received
func (pm *PhaseManager) HandleBallotNumber(ballotNumber *cpb.BallotNumber) bool {
	// Compare ballot numbers; return true if ballot is valid and false if not
	switch compare := utils.CompareBallotNumbers(ballotNumber, pm.GetBallotNumber()); compare {
	case 1:
		// Update state and stop timer
		pm.SetBallotNumber(ballotNumber)
		pm.SetLeader(ballotNumber.NodeID)
		pm.ResetTimerCtx()
		pm.CancelProposerCtx()

		log.Infof("[HandleBallotNumber] Changed ballot number to %s", utils.LoggingString(ballotNumber))

		return true
	case 0:
		return true
	case -1:
		return false
	default:
		log.Panicf("Invalid ballot number (%s vs %s) comparison: %d", utils.LoggingString(pm.GetBallotNumber()), utils.LoggingString(ballotNumber), compare)
		return false
	}
}
