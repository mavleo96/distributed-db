package paxos

import (
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
)

// AcceptRequestHandler handles the accept request for backup node
func (a *Acceptor) AcceptRequestHandler(acceptMessage *paxospb.AcceptMessage) (*paxospb.AcceptedMessage, error) {

	// Check and update phase
	if !a.phaseManager.HandleBallotNumber(acceptMessage.B) {
		log.Warnf("[Acceptor] Ballot number %s is lower than promised ballot number %s", utils.LoggingString(acceptMessage.B), utils.LoggingString(a.phaseManager.GetBallotNumber()))
		return nil, errors.New("ballot number is lower than promised ballot number")
	}

	// Ignore if below checkpointed sequence number
	if acceptMessage.SequenceNum <= a.stateLog.GetLastCheckpointedSequenceNum() {
		log.Infof("[Acceptor] Ignored accept request for sequence number %d since it is below checkpointed sequence number %d", acceptMessage.SequenceNum, a.stateLog.GetLastCheckpointedSequenceNum())
		// return nil, status.Errorf(codes.FailedPrecondition, "sequence number is below checkpointed sequence number")
		return nil, nil
	}

	// Create record if not exists
	a.stateLog.CreateRecordIfNotExists(acceptMessage.B, acceptMessage.SequenceNum, acceptMessage.Message, acceptMessage.Phase)
	if a.stateLog.GetPendingCount() > 0 {
		a.phaseManager.Timer.StartIfNotRunning()
	}

	// Acquire locks for the request if not executed
	req := acceptMessage.Message.Transaction
	if req.Type != bankpb.Type_TYPE_NOOP && !a.stateLog.IsExecuted(acceptMessage.SequenceNum, acceptMessage.Phase) {
		if !a.executor.AcquireLocks(acceptMessage.Message) {
			log.Warnf("[Acceptor] Locks: Failed to acquire locks for request %s", utils.LoggingString(acceptMessage.Message))
			return nil, errors.New("locks not acquired")
		}
		log.Infof("[Acceptor] Locks: Acquired locks for request %s", utils.LoggingString(acceptMessage.Message))
	} else {
		log.Infof("[Acceptor] Locks: Locks not needed to acquire for request %s since it is already executed", utils.LoggingString(acceptMessage.Message))
	}

	// Update record state
	a.stateLog.SetAccepted(acceptMessage.SequenceNum, acceptMessage.Phase)
	log.Infof("[Acceptor] Accepted %s", utils.LoggingString(acceptMessage))

	return &paxospb.AcceptedMessage{
		B:           acceptMessage.B,
		SequenceNum: acceptMessage.SequenceNum,
		Phase:       acceptMessage.Phase,
		Message:     acceptMessage.Message,
		NodeID:      a.id,
	}, nil
}

// CommitRequestHandler handles the commit request for backup node
func (a *Acceptor) CommitRequestHandler(commitMessage *paxospb.CommitMessage) (*emptypb.Empty, error) {

	// Check and update phase
	if !a.phaseManager.HandleBallotNumber(commitMessage.B) {
		log.Warnf("[Acceptor] Ballot number %s is lower than promised ballot number %s", utils.LoggingString(commitMessage.B), utils.LoggingString(a.phaseManager.GetBallotNumber()))
		return nil, errors.New("ballot number is lower than promised ballot number")
	}

	// Ignore if below checkpointed sequence number
	if commitMessage.SequenceNum <= a.stateLog.GetLastCheckpointedSequenceNum() {
		log.Infof("[Acceptor] Ignored commit request for sequence number %d since it is below checkpointed sequence number %d", commitMessage.SequenceNum, a.stateLog.GetLastCheckpointedSequenceNum())
		// return &emptypb.Empty{}, status.Errorf(codes.FailedPrecondition, "sequence number is below checkpointed sequence number")
		return &emptypb.Empty{}, nil
	}

	// Create record if not exists
	a.stateLog.CreateRecordIfNotExists(commitMessage.B, commitMessage.SequenceNum, commitMessage.Message, commitMessage.Phase)
	if a.stateLog.GetPendingCount() > 0 {
		a.phaseManager.Timer.StartIfNotRunning()
	}

	// Acquire locks for the request if not executed
	req := commitMessage.Message.Transaction
	if req.Type != bankpb.Type_TYPE_NOOP && !a.stateLog.IsExecuted(commitMessage.SequenceNum, commitMessage.Phase) {
		if !a.executor.AcquireLocks(commitMessage.Message) {
			log.Warnf("[Acceptor] Locks: Failed to acquire locks for request %s", utils.LoggingString(commitMessage.Message))
			return nil, errors.New("locks not acquired")
		}
		log.Infof("[Acceptor] Locks: Acquired locks for request %s", utils.LoggingString(commitMessage.Message))
	} else {
		log.Infof("[Acceptor] Locks: Locks not needed to acquire for request %s since it is already executed", utils.LoggingString(commitMessage.Message))
	}

	// Update record state
	a.stateLog.SetCommitted(commitMessage.SequenceNum, commitMessage.Phase)
	log.Infof("[Acceptor] Committed %s", utils.LoggingString(commitMessage))

	// Trigger execution if not executed
	go func() {
		if !a.stateLog.IsExecuted(commitMessage.SequenceNum, commitMessage.Phase) {
			resultCh := make(chan int64, 1)
			a.executor.GetExecutionTriggerChannel() <- executor.ExecuteRequest{
				SequenceNum: commitMessage.SequenceNum,
				ResultCh:    resultCh,
				Phase:       commitMessage.Phase,
			}
			<-resultCh

			// Check if pending count is 0
			if a.stateLog.GetPendingCount() > 0 {
				a.phaseManager.Timer.Reset()
			} else {
				a.phaseManager.Timer.StopIfRunning()
			}
		}

		// Try checkpoint handler if sequence number is a multiple of k
		if commitMessage.SequenceNum%a.config.K == 0 {
			a.checkpointer.BackupTryCheckpointHandler(commitMessage.SequenceNum)
		}
	}()

	return &emptypb.Empty{}, nil
}

// NewViewRequestHandler handles the new view request for backup node
func (a *Acceptor) NewViewRequestHandler(newViewMessage *paxospb.NewViewMessage) error {
	// Check and update phase
	// TODO: possible bug if new view request is for lower ballot number
	a.phaseManager.Timer.StopIfRunningAndReduceBackoff()
	if a.stateLog.GetPendingCount() > 0 {
		a.phaseManager.Timer.Reset()
	}
	if !a.phaseManager.HandleBallotNumber(newViewMessage.B) {
		log.Warnf("[Acceptor] Ballot number %s is lower than promised ballot number %s", utils.LoggingString(newViewMessage.B), utils.LoggingString(a.phaseManager.GetBallotNumber()))
		return errors.New("ballot number is lower than promised ballot number")
	}

	return nil
}
