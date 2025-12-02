package paxos

import (
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	pb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// Response Constants

// EmptyTransactionResponse is the response returned when a transaction is unsuccessful
var EmptyTransactionResponse = &bankpb.TransactionResponse{}

// NoOperation is the request returned when no operation is needed
var NoOpTransaction = &bankpb.Transaction{Type: bankpb.Type_TYPE_NOOP}
var NoOperationRequest = &bankpb.TransactionRequest{Transaction: NoOpTransaction}

// Message Utilities

// aggregateAckMessages aggregates the accepted messages from all ack messages
func aggregateAckMessages(newBallotNumber *pb.BallotNumber, ackMessages []*paxospb.AckMessage) (int64, []*paxospb.AcceptMessage) {
	// Get highest checkpointed sequence number in ack messages
	highestCheckpointedSequenceNum := int64(0)
	for _, ackMessage := range ackMessages {
		if ackMessage.SequenceNum > highestCheckpointedSequenceNum {
			highestCheckpointedSequenceNum = ackMessage.SequenceNum
		}
	}

	// Aggregate accepted messages from all ack messages, starting from highest checkpointed sequence number
	acceptedMessagesMap := make(map[int64]*paxospb.AcceptedMessage, 100)
	maxSequenceNum := highestCheckpointedSequenceNum
	for _, ackMessage := range ackMessages {
		for _, acceptedMessage := range ackMessage.AcceptLog {
			sequenceNum := acceptedMessage.SequenceNum
			if sequenceNum <= highestCheckpointedSequenceNum {
				continue
			}
			if sequenceNum > maxSequenceNum {
				maxSequenceNum = sequenceNum
			}
			if msg, exists := acceptedMessagesMap[sequenceNum]; !exists || utils.CompareBallotNumbers(acceptedMessage.B, msg.B) == 1 {
				acceptedMessagesMap[sequenceNum] = acceptedMessage
			}
		}
	}

	// Created sorted accept messages; fill in the gaps with no-op messages
	sortedAcceptMessages := make([]*paxospb.AcceptMessage, maxSequenceNum-highestCheckpointedSequenceNum)
	for sequenceNum := highestCheckpointedSequenceNum + 1; sequenceNum <= maxSequenceNum; sequenceNum++ {
		idx := sequenceNum - highestCheckpointedSequenceNum - 1
		if msg, exists := acceptedMessagesMap[sequenceNum]; exists {
			sortedAcceptMessages[idx] = &paxospb.AcceptMessage{
				B:           newBallotNumber,
				SequenceNum: sequenceNum,
				Message:     msg.Message,
			}
		} else {
			sortedAcceptMessages[idx] = &paxospb.AcceptMessage{
				B:           newBallotNumber,
				SequenceNum: sequenceNum,
				Message:     NoOperationRequest,
			}
		}
	}
	return highestCheckpointedSequenceNum, sortedAcceptMessages
}
