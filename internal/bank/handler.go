package bank

import (
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	log "github.com/sirupsen/logrus"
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
func (s *BankServer) ForwardToLeaderHandler(req *bankpb.TransactionRequest) error {
	// return s.TransferRequest(ctx, req)
	return nil
}
