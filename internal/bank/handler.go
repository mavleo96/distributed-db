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

	receiverClusterID := s.shardMap[req.Transaction.Receiver]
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

	err := s.PaxosServer.HandleTransactionRequest(req, paxospb.PhaseType_PHASE_PREPARE)
	if err != nil {
		return err
	}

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
	balance, err := s.PaxosServer.GetExecutor().GetBalance(req.Transaction.Sender)
	s.PaxosServer.GetExecutor().ReleaseLocks(req)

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

	// TODO: Temporary logic; IGNORE IF REQUEST IS READ
	if req.Transaction.Type == bankpb.Type_TYPE_READ {
		log.Warnf("[ForwardToLeaderHandler] Ignored read request %s", utils.LoggingString(req))
		return status.Errorf(codes.Aborted, "read request")
	}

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
