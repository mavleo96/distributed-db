package bank

import (
	"context"
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IntraClusterRequestHandler handles the intra-cluster request
func (s *BankServer) IntraClusterRequestHandler(req *bankpb.TransactionRequest) error {
	log.Infof("[IntraClusterRequestHandler] Handling intra-cluster request: %s", utils.LoggingString(req.Transaction))
	return s.PaxosServer.HandleTransactionRequest(req, paxospb.PhaseType_PHASE_NULL)
}

// InterClusterRequestHandler handles the inter-cluster request
func (s *BankServer) InterClusterRequestHandler(req *bankpb.TransactionRequest) error {
	log.Infof("[InterClusterRequestHandler] Handling inter-cluster request: %s", utils.LoggingString(req.Transaction))

	// Validation checks:
	// 1. Acquire locks for the request
	if !s.DB.AcquireLocks(req) {
		return errors.New("locks not acquired")
	}
	// TODO: there could a race condition here if the balance is changed between the time the locks are acquired and the time the balance is checked
	// 2. Check balance
	balances, err := s.DB.GetBalances([]int64{req.Transaction.Sender})
	if err != nil {
		s.DB.ReleaseLocks(req)
		return err
	}
	// 3. If low balance, initiate intracluster request
	if balances[req.Transaction.Sender] < req.Transaction.Amount {
		return s.IntraClusterRequestHandler(req)
	}
	// Checks passed; initiate transaction

	// Initiate 2PC protocol
	receiverClusterID := s.GetClusterID(req.Transaction.Receiver)
	responseCh := make(chan twopcpb.ResponseType, 1)
	go func() {
		resp, err := s.TwoPCServer.InitiatePreparePhaseRequest(s.PaxosServer.GetProposerCtx(), req, receiverClusterID)
		if err != nil {
			log.Errorf("[InterClusterRequestHandler] Failed to send prepare request: %v", err)
			responseCh <- twopcpb.ResponseType_RESP_NULL
		} else {
			responseCh <- resp
		}
		close(responseCh)
	}()

	// Handle transaction request for prepare phase
	err = s.PaxosServer.HandleTransactionRequest(req, paxospb.PhaseType_PHASE_PREPARE)
	if err != nil {
		return err
	}

	// Wait for prepare phase response
	var commitPhaseType paxospb.PhaseType
	prepareResp := <-responseCh
	switch prepareResp {
	case twopcpb.ResponseType_RESP_ABORT:
		commitPhaseType = paxospb.PhaseType_PHASE_ABORT
	case twopcpb.ResponseType_RESP_PREPARED:
		commitPhaseType = paxospb.PhaseType_PHASE_COMMIT
		go s.TwoPCServer.InitiateCommitPhaseRequest(s.PaxosServer.GetProposerCtx(), req, twopcpb.ResponseType_RESP_COMMIT, receiverClusterID)
	default:
		commitPhaseType = paxospb.PhaseType_PHASE_ABORT
		go s.TwoPCServer.InitiateCommitPhaseRequest(s.PaxosServer.GetProposerCtx(), req, twopcpb.ResponseType_RESP_ABORT, receiverClusterID)
	}

	// Handle transaction request for commit phase
	err = s.PaxosServer.HandleTransactionRequest(req, commitPhaseType)
	if err != nil {
		return err
	}
	return nil
}

// ReadRequestHandler handles the read request
func (s *BankServer) ReadRequestHandler(req *bankpb.TransactionRequest) (int64, error) {
	log.Infof("[ReadRequestHandler] Handling read request: %s", utils.LoggingString(req.Transaction))
	// Check locks
	if !s.PaxosServer.GetExecutor().AcquireLocks(req) {
		return -1, errors.New("locks not acquired")
	}

	// Get balance and release locks
	balance, err := s.DB.GetBalance(req.Transaction.Sender)
	s.DB.ReleaseLocks(req)
	if err != nil {
		return -1, err
	}

	return balance, nil
}

// ForwardToLeaderHandler forwards the request to the leader
func (s *BankServer) ForwardToLeaderHandler(req *bankpb.TransactionRequest, currentBallotNumber *cpb.BallotNumber) error {

	// Check dedup table
	_, executed := s.PaxosServer.GetDedupTable().GetResult(req.Sender, req.Timestamp)
	if executed {
		log.Warnf("[ForwardToLeaderHandler] Ignored %s; Already processed", utils.LoggingString(req))
		return status.Errorf(codes.AlreadyExists, "already processed")
	}

	// If request is already accepted in current ballot number, return empty transaction response
	sequenceNum := s.PaxosServer.GetStateLog().GetSequenceNumber(req)
	ballotNumber := s.PaxosServer.GetStateLog().GetBallotNumber(sequenceNum)
	// if s.PaxosServer.GetStateLog().IsAccepted(sequenceNum) && utils.CompareBallotNumbers(ballotNumber, currentBallotNumber) == 0 {
	if s.PaxosServer.GetStateLog().Exists(sequenceNum) && utils.CompareBallotNumbers(ballotNumber, currentBallotNumber) == 0 {
		log.Warnf("[ForwardToLeaderHandler] Request %s already accepted", utils.LoggingString(req))
		return status.Errorf(codes.Aborted, "not leader; already accepted")
	}

	// Logger: Add received transaction request
	s.logger.AddReceivedTransactionRequest(req)

	// // TODO: Temporary logic; IGNORE IF REQUEST IS READ
	// if req.Transaction.Type == bankpb.Type_TYPE_READ {
	// 	s.PaxosServer.GetTimer().StartIfNotRunning()
	// 	log.Warnf("[ForwardToLeaderHandler] Ignored read request %s", utils.LoggingString(req))
	// 	return status.Errorf(codes.Aborted, "read request")
	// }

	// Start timer if request is not already accepted
	if sequenceNum == 0 || s.PaxosServer.GetStateLog().GetPendingCount() > 0 {
		s.PaxosServer.GetTimer().StartIfNotRunning()
	}

	// Forward request to leader
	go func(leader string, req *bankpb.TransactionRequest) {
		s.logger.AddForwardedTransactionRequest(req)

		log.Infof("[ForwardToLeaderHandler] Forwarding request %s to leader %s", utils.LoggingString(req), leader)
		s.peers[leader].BankClient.ForwardRequest(context.Background(), req)
	}(currentBallotNumber.NodeID, req)

	return status.Errorf(codes.Aborted, "not leader; forwarded to leader")
}

func (s *BankServer) ForwardReadToLeaderHandler(req *bankpb.TransactionRequest, currentBallotNumber *cpb.BallotNumber) error {
	leader := currentBallotNumber.NodeID
	s.PaxosServer.GetTimer().StartIfNotRunning()

	log.Infof("[ForwardReadToLeaderHandler] Forwarding read request %s to leader %s", utils.LoggingString(req), leader)
	resp, err := s.peers[leader].BankClient.ForwardReadRequest(context.Background(), req)
	if err != nil {
		return err
	}
	if !resp.Value {
		log.Warnf("[ForwardReadToLeaderHandler] Forward read request %s to leader %s failed", utils.LoggingString(req), leader)
		return status.Errorf(codes.Aborted, "forward read request failed")
	}
	log.Infof("[ForwardReadToLeaderHandler] Forward read request %s to leader %s successful", utils.LoggingString(req), leader)
	s.PaxosServer.GetTimer().StopIfRunning()

	return nil
}
