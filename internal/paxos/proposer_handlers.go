package paxos

import (
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// HandleTransactionRequest handles the transaction request and returns the sequence number
func (p *Proposer) HandleTransactionRequest(req *bankpb.TransactionRequest, phase paxospb.PhaseType) error {
	// Get current ballot number
	currentBallotNumber := p.phaseManager.GetBallotNumber()

	// Acquire locks for the request
	if !p.executor.AcquireLocks(req) {
		log.Warnf("[Proposer] Locks: Failed to acquire locks for request %s", utils.LoggingString(req))
		return errors.New("locks not acquired")
	}
	log.Infof("[Proposer] Locks: Acquired locks for request %s", utils.LoggingString(req))

	// Assign a sequence number and create a record if it doesn't exist
	sequenceNum := p.stateLog.AssignSequenceNumberAndCreateRecord(currentBallotNumber, req, phase)
	log.Infof("[Proposer] Assigned sequence number %d for request %s", sequenceNum, utils.LoggingString(req))

	if p.stateLog.GetPendingCount() > 0 {
		p.phaseManager.Timer.StartIfNotRunning()
	}

	// Release locks for the request if already executed
	if p.stateLog.IsExecuted(sequenceNum, phase) {
		p.executor.ReleaseLocks(req)
		log.Infof("[Proposer] Locks: Released locks for request since it is already executed %s", utils.LoggingString(req))
	}

	// Note: We are accepting the request even if the timer is expired; but this maybe handled in transfer.go where this function is called
	select {
	case <-p.phaseManager.GetProposerCtx().Done():
		// Release locks for the request
		p.executor.ReleaseLocks(req)
		log.Infof("[Proposer] Locks: Released locks for request since proposer context is cancelled %s", utils.LoggingString(req))
		return errors.New("not leader/proposer")
	default:
	}

	// Run accept phase and set accepted flag
	if !p.stateLog.IsCommitted(sequenceNum, phase) {
		acceptedCh := make(chan error, 1)
		go func() {
			accepted, err := p.RunAcceptPhase(sequenceNum, currentBallotNumber, p.stateLog.GetRequest(sequenceNum), phase)
			if err != nil {
				acceptedCh <- err
			}
			if !accepted {
				acceptedCh <- errors.New("insufficient quorum")
			}
			acceptedCh <- nil
		}()

		// Wait for accepted phase to complete
		select {
		case err := <-acceptedCh:
			if err != nil {
				return err
			}
		case <-p.phaseManager.GetProposerCtx().Done():
			log.Warnf("[Proposer] Accept phase cancelled for request %s while waiting for accepted messages", utils.LoggingString(req))
			return errors.New("not leader/proposer")
		}
	}

	// Run commit phase and set committed flag
	err := p.RunCommitPhase(sequenceNum, currentBallotNumber, p.stateLog.GetRequest(sequenceNum), phase)

	// Send checkpoint message if sequence number is a multiple of k and purge
	if err == nil && sequenceNum%p.config.K == 0 {
		// Check if checkpoint is available
		if p.executor.GetCheckpoint(sequenceNum) != nil {
			digest := p.executor.GetCheckpoint(sequenceNum).Digest
			p.SendCheckpointMessage(sequenceNum, digest)
			p.checkpointer.Purge(sequenceNum)
		}
	}

	return err
}

// RunAcceptPhase sends an accept request to all peers and returns the response from each peer
func (p *Proposer) RunAcceptPhase(sequenceNum int64, ballotNumber *cpb.BallotNumber, req *bankpb.TransactionRequest, phase paxospb.PhaseType) (bool, error) {
	// Set accepted flag and create accept message
	p.stateLog.SetAccepted(sequenceNum, phase)
	acceptMessage := &paxospb.AcceptMessage{
		B:           ballotNumber,
		SequenceNum: sequenceNum,
		Phase:       phase,
		Message:     req,
	}

	// Multicast accept request to all peers
	responseCh := make(chan bool, p.config.N-1)
	go p.SendAcceptMessage(acceptMessage, responseCh)

	// Wait for responses and check if quorum of accepts is reached
	acceptedCount := int64(1)
	for a := range responseCh {
		if a {
			acceptedCount++
		}
		if acceptedCount >= p.config.F+1 {
			log.Infof("[Proposer] Accept phase successful for request %s", utils.LoggingString(acceptMessage))
			return true, nil
		}
	}
	log.Warnf("[Proposer] Accept phase failed for request %s: insufficient quorum", utils.LoggingString(acceptMessage))
	return false, nil
}

// RunCommitPhase commits the transaction request
func (p *Proposer) RunCommitPhase(sequenceNum int64, ballotNumber *cpb.BallotNumber, req *bankpb.TransactionRequest, phase paxospb.PhaseType) error {
	// Set committed flag and create commit message
	p.stateLog.SetCommitted(sequenceNum, phase)
	commitMessage := &paxospb.CommitMessage{
		B:           ballotNumber,
		SequenceNum: sequenceNum,
		Phase:       phase,
		Message:     req,
	}

	// Broadcast commit request to all peers
	go p.BroadcastCommitMessage(commitMessage)

	// If not executed, trigger execution
	if !p.stateLog.IsExecuted(sequenceNum, phase) {
		resultCh := make(chan int64, 1)
		p.executor.GetExecutionTriggerChannel() <- executor.ExecuteRequest{
			SequenceNum: sequenceNum,
			ResultCh:    resultCh,
			Phase:       phase,
		}
		<-resultCh

		// Check if pending count is 0
		if p.stateLog.GetPendingCount() > 0 {
			p.phaseManager.Timer.Reset()
		} else {
			p.phaseManager.Timer.StopIfRunning()
		}
	}

	return nil
}

// RunNewViewPhase runs the new view phase
func (p *Proposer) RunNewViewPhase(ballotNumber *cpb.BallotNumber, checkpointedSequenceNum int64, acceptMessages []*paxospb.AcceptMessage) {
	// Create new view message
	newViewMessage := &paxospb.NewViewMessage{
		B:           ballotNumber,
		SequenceNum: checkpointedSequenceNum,
		AcceptLog:   acceptMessages,
	}
	log.Infof("[RunNewViewPhase] Sending new view request to all peers for ballot number %s", utils.LoggingString(ballotNumber))

	// Multicast new view request to all peers
	responseCh := make(chan *paxospb.AcceptedMessage, 100)
	go p.SendNewViewMessage(newViewMessage, responseCh)

	// Wait for responses and check if quorum of accepts is reached
	acceptedCountMap := make(map[int]int64, 100) // accept message index -> accepted count
	for {
		// Accept messages are processed until context is cancelled or response channel is closed
		select {
		case <-p.phaseManager.GetProposerCtx().Done():
			log.Infof("[RunNewViewPhase] New view phase cancelled for ballot number %s", utils.LoggingString(ballotNumber))
			return
		case acceptedMessage, ok := <-responseCh:
			if !ok {
				log.Infof("[RunNewViewPhase] New view phase completed for ballot number %s", utils.LoggingString(ballotNumber))
				return
			}
			idx := getIdxFromAcceptMessage(acceptedMessage.SequenceNum, acceptedMessage.Phase, acceptMessages)
			acceptedCountMap[idx]++
			if acceptedCountMap[idx] == p.config.F {
				log.Infof("[RunNewViewPhase] Running commit phase for sequence number %d, phase %s", acceptedMessage.SequenceNum, acceptedMessage.Phase.String())
				go p.RunCommitPhase(acceptedMessage.SequenceNum, ballotNumber, acceptedMessage.Message, acceptedMessage.Phase)
			}
		}
	}
}

func getIdxFromAcceptMessage(sequenceNum int64, phase paxospb.PhaseType, acceptLog []*paxospb.AcceptMessage) int {
	for i, acceptMessage := range acceptLog {
		if acceptMessage.SequenceNum == sequenceNum && acceptMessage.Phase == phase {
			return i
		}
	}
	log.Fatalf("[getIdxFromAcceptMessage] Accept message for sequence number %d, phase %s not found in accept log", sequenceNum, phase.String())
	return -1
}
