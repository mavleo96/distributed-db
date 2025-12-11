package bank

import (
	"context"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TransferRequest is a RPC handler for the TransferRequest service
func (s *BankServer) TransferRequest(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {
	if !s.config.GetAlive() {
		log.Warnf("Node %s is not alive", s.ID)
		return nil, status.Errorf(codes.Unavailable, "node not alive")
	}

	// Note: race condition in intiate prepare to elected event
	// Ballot number is set before elected event; transfer request can be skipped by proposer context since it is not reset yet
	// Then timer won't increase
	// So reset timer context before initiating prepare handler and cancel it if election fails

	// Ignore if timer context is cancelled
	select {
	case <-s.PaxosServer.GetTimerCtx().Done():
		log.Warnf("[TransferRequest] Timer context cancelled; ignoring request %s", utils.LoggingString(req))
		signalCh := make(chan bool, 1)
		initiateElectionRequest := paxos.InitiateElectionRequest{
			ExpiredTime: time.Now(),
			SignalCh:    signalCh,
		}
		s.PaxosServer.GetInitiateElectionCh() <- initiateElectionRequest
		okToContinue := <-signalCh
		if !okToContinue {
			log.Warnf("[TransferRequest] Leader election failed; ignoring request %s", utils.LoggingString(req))
			return EmptyTransactionResponse, status.Errorf(codes.Aborted, "leader election failed")
		}
	default:
	}

	// Get current ballot number
	currentBallotNumber := s.PaxosServer.GetBallotNumber()
	log.Infof("[TransferRequest] Request %s to be processed with current ballot number: %s", utils.LoggingString(req), utils.LoggingString(currentBallotNumber))

	// Forward request to leader
	if currentBallotNumber.NodeID != s.ID {
		err := s.ForwardToLeaderHandler(req, currentBallotNumber)
		if err != nil {
			return EmptyTransactionResponse, status.Error(codes.Aborted, err.Error())
		}
	}

	// Leader logic

	// Ignore if proposer context not reset yet
	select {
	case <-s.PaxosServer.GetProposerCtx().Done():
		log.Warnf("[TransferRequest] Proposer context cancelled/not reset yet; ignoring request %s at %d", utils.LoggingString(req), time.Now().UnixMilli())
		return EmptyTransactionResponse, status.Errorf(codes.Aborted, "proposer context cancelled/not reset yet")
	default:
	}

	// Logger: Add received transaction request
	s.logger.AddReceivedTransactionRequest(req)

	// Duplicate requests with same timestamp are not ignored since the reply could have been lost
	result, executed := s.PaxosServer.GetDedupTable().GetResult(req.Sender, req.Timestamp)
	if executed {
		response := &bankpb.TransactionResponse{
			B:         currentBallotNumber,
			Timestamp: req.Timestamp,
			Sender:    req.Sender,
			Result:    result,
		}
		// Logger: Add sent transaction response
		s.logger.AddSentTransactionResponse(response)

		return response, nil
	}

	// // Older timestamp requests are ignored
	// if timestamp != 0 && req.Timestamp < timestamp {
	// 	log.Warnf("[TransferRequest] Ignored %s; Last reply timestamp %d", utils.LoggingString(req), timestamp)
	// 	return paxos.EmptyTransactionResponse, status.Errorf(codes.AlreadyExists, "old timestamp")
	// }

	// Handle transaction request
	var err error
	switch req.Transaction.Type {
	case bankpb.Type_TYPE_READ:
		balance, err := s.ReadRequestHandler(req)
		if err != nil {
			return EmptyTransactionResponse, status.Error(codes.FailedPrecondition, err.Error())
		}
		response := &bankpb.TransactionResponse{
			B:         currentBallotNumber,
			Timestamp: req.Timestamp,
			Sender:    req.Sender,
			Result:    balance,
		}
		s.logger.AddSentTransactionResponse(response)
		return response, nil

	case bankpb.Type_TYPE_SEND:
		if s.isIntraclusterRequest(req.Transaction) {
			err = s.IntraClusterRequestHandler(req)
		} else {
			err = s.InterClusterRequestHandler(req)
		}
	default:
		log.Fatalf("[TransferRequest] Invalid transaction type: %s", utils.LoggingString(req))
	}
	if err != nil {
		return EmptyTransactionResponse, status.Error(codes.FailedPrecondition, err.Error())
	}

	// Create transaction response from dedup table
	// TODO: result can be -1000 if there is a bug in the code
	result, _ = s.PaxosServer.GetDedupTable().GetResult(req.Sender, req.Timestamp)
	response := &bankpb.TransactionResponse{
		B:         currentBallotNumber,
		Timestamp: req.Timestamp,
		Sender:    req.Sender,
		Result:    result,
	}

	// Logger: Add sent transaction response
	s.logger.AddSentTransactionResponse(response)

	return response, nil
}

// findTransactionType finds the type of transaction and the cluster of the receiver
// Returns: isIntraclusterRequest
func (s *BankServer) isIntraclusterRequest(t *bankpb.Transaction) bool {
	// Check which cluster the receiver is in
	if s.shardMap[t.Receiver] == s.Node.ClusterID {
		return true
	}
	return false
}
