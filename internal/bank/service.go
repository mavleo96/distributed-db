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
	"google.golang.org/protobuf/proto"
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
		// Check dedup table
		// timestamp, _ := s.dedupTable.GetLastResult(req.Sender)
		_, executed := s.PaxosServer.GetDedupTable().GetResult(req.Sender, req.Timestamp)
		if executed {
			log.Warnf("[TransferRequest] Ignored %s; Already processed", utils.LoggingString(req))
			return EmptyTransactionResponse, status.Errorf(codes.AlreadyExists, "already processed")
		}

		// If request is already accepted in current ballot number, return empty transaction response
		sequenceNum := s.PaxosServer.GetStateLog().GetSequenceNumber(req)
		if s.PaxosServer.GetStateLog().IsAccepted(sequenceNum) && proto.Equal(s.PaxosServer.GetStateLog().GetBallotNumber(sequenceNum), currentBallotNumber) {
			log.Warnf("[TransferRequest] Request %s already accepted", utils.LoggingString(req))
			return EmptyTransactionResponse, status.Errorf(codes.Aborted, "not leader; already accepted")
		}

		// Logger: Add received transaction request
		s.logger.AddReceivedTransactionRequest(req)

		// Start timer if request is not already accepted
		if sequenceNum == 0 || s.PaxosServer.GetStateLog().GetPendingCount() > 0 {
			s.PaxosServer.GetTimer().StartIfNotRunning()
		}

		// Forward request to leader
		leader := currentBallotNumber.NodeID
		go s.ForwardToLeader(leader, req)
		return EmptyTransactionResponse, status.Errorf(codes.Aborted, "not leader; forwarded to leader")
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
		// err = s.ReadRequestHandler(req)
		balance, err := s.ReadRequestHandler(req)
		if err != nil {
			return EmptyTransactionResponse, status.Error(codes.FailedPrecondition, err.Error())
		}
		result = balance
		response := &bankpb.TransactionResponse{
			B:         currentBallotNumber,
			Timestamp: req.Timestamp,
			Sender:    req.Sender,
			Result:    result,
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

// ReadOnlyRequest is a read-only request to the bank server
func (s *BankServer) ReadOnlyRequest(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {

	// TODO: Temporary logic
	balance, err := s.DB.GetBalance(req.Transaction.Sender)
	if err != nil {
		return nil, err
	}
	log.Infof("ReadOnlyRequest: %s, Balance: %d", req.Transaction.String(), balance)

	return &bankpb.TransactionResponse{
		B:         s.PaxosServer.GetBallotNumber(),
		Timestamp: req.Timestamp,
		Sender:    req.Sender,
		Result:    balance,
	}, nil
}

// ForwardToLeader forwards the request to the leader
func (s *BankServer) ForwardToLeader(leader string, req *bankpb.TransactionRequest) {
	// Logger: Add forwarded transaction request
	s.logger.AddForwardedTransactionRequest(req)

	// Forward request to leader
	log.Infof("[ForwardToLeader] Forwarding request %s to leader %s", utils.LoggingString(req), leader)
	s.peers[leader].BankClient.ForwardRequest(context.Background(), req)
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
