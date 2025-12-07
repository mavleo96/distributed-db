package paxos

import (
	"context"
	"fmt"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// PrintLog prints the accept log, last reply timestamp, and accepted messages
func (s *PaxosServer) PrintLog(ctx context.Context, req *emptypb.Empty) (*emptypb.Empty, error) {
	fmt.Println("Sent Prepare Messages:")
	for _, message := range s.logger.GetSentPrepareMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Prepare Messages:")
	for _, message := range s.logger.GetReceivedPrepareMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Ack Messages:")
	for _, message := range s.logger.GetSentAckMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Ack Messages:")
	for _, message := range s.logger.GetReceivedAckMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Accept Messages:")
	for _, message := range s.logger.GetSentAcceptMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Accept Messages:")
	for _, message := range s.logger.GetReceivedAcceptMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Accepted Messages:")
	for _, message := range s.logger.GetSentAcceptedMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Accepted Messages:")
	for _, message := range s.logger.GetReceivedAcceptedMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Commit Messages:")
	for _, message := range s.logger.GetSentCommitMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Commit Messages:")
	for _, message := range s.logger.GetReceivedCommitMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Checkpoint Messages:")
	for _, message := range s.logger.GetSentCheckpointMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Checkpoint Messages:")
	for _, message := range s.logger.GetReceivedCheckpointMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Catchup Request Messages:")
	for _, message := range s.logger.GetSentCatchupRequestMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Catchup Request Messages:")
	for _, message := range s.logger.GetReceivedCatchupRequestMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Catchup Messages:")
	for _, message := range s.logger.GetSentCatchupMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Catchup Messages:")
	for _, message := range s.logger.GetReceivedCatchupMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Get Checkpoint Messages:")
	for _, message := range s.logger.GetSentGetCheckpointMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Get Checkpoint Messages:")
	for _, message := range s.logger.GetReceivedGetCheckpointMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Checkpoint:")
	for _, message := range s.logger.GetSentCheckpoint() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Checkpoint:")
	for _, message := range s.logger.GetReceivedCheckpoint() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received Transaction Requests:")
	for _, message := range s.logger.GetReceivedTransactionRequests() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Forwarded Transaction Requests:")
	for _, message := range s.logger.GetForwardedTransactionRequests() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Sent Transaction Responses:")
	for _, message := range s.logger.GetSentTransactionResponses() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	return &emptypb.Empty{}, nil
}

// PrintBalance prints the balance of the server
func (s *PaxosServer) PrintBalance(ctx context.Context, req *wrapperspb.Int64Value) (*wrapperspb.Int64Value, error) {
	balance, err := s.executor.GetBalance(req.Value)
	if err != nil {
		return nil, err
	}

	return &wrapperspb.Int64Value{Value: balance}, nil
}

// PrintDB prints the database
func (s *PaxosServer) PrintDB(ctx context.Context, req *emptypb.Empty) (*bankpb.AccountBalances, error) {
	dbState, err := s.executor.GetDBState()
	if err != nil {
		return nil, err
	}

	// Find modified accounts from state log
	modifiedAccounts := []int64{}
	for i := s.stateLog.GetLastCheckpointedSequenceNum() + 1; i <= s.stateLog.MaxSequenceNum(); i++ {
		if !s.stateLog.Exists(i) {
			continue
		}
		request := s.stateLog.GetRequest(i)
		if request.Transaction.Type == bankpb.Type_TYPE_SEND {
			modifiedAccounts = append(modifiedAccounts, request.Transaction.Sender)
			modifiedAccounts = append(modifiedAccounts, request.Transaction.Receiver)
		}
	}

	// Sort client ids
	clientIDs := utils.Keys(dbState)
	slices.Sort(clientIDs)

	// Print by client id
	for _, clientID := range clientIDs {
		if slices.Contains(modifiedAccounts, clientID) {
			fmt.Printf("Balance: %d: %d\n", clientID, dbState[clientID])
		}
	}
	fmt.Println("")
	return &bankpb.AccountBalances{Balances: dbState}, nil
}

// PrintStatus prints the status of the server
func (s *PaxosServer) PrintStatus(ctx context.Context, req *wrapperspb.Int64Value) (*emptypb.Empty, error) {
	printRange := []int64{req.Value}
	if req.Value == 0 {
		log.Infof("[PrintStatus] Printing all sequence numbers in range (%d, %d)", s.stateLog.GetLastCheckpointedSequenceNum()+1, s.stateLog.MaxSequenceNum()+1)
		printRange = utils.Range(s.stateLog.GetLastCheckpointedSequenceNum()+1, s.stateLog.MaxSequenceNum()+1)
	}

	for _, i := range printRange {
		if !s.stateLog.Exists(i) {
			fmt.Println(s.stateLog.GetLogString(i), "nil")
			continue
		}
		fmt.Println(s.stateLog.GetLogString(i))
	}
	fmt.Println("")

	return &emptypb.Empty{}, nil
}

// PrintView prints the view of the server
func (s *PaxosServer) PrintView(ctx context.Context, req *emptypb.Empty) (*emptypb.Empty, error) {
	fmt.Println("Sent new view messages:")
	for _, message := range s.logger.GetSentNewViewMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	fmt.Println("Received new view messages:")
	for _, message := range s.logger.GetReceivedNewViewMessages() {
		fmt.Println(utils.FormattedLoggingString(message))
	}
	fmt.Println("")

	return &emptypb.Empty{}, nil
}
