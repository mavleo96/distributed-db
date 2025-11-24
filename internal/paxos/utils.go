package paxos

import (
	"crypto/rand"
	"math/big"
	"time"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// Response Utilities

// UnsuccessfulTransactionResponse is the response returned when a transaction is unsuccessful
var UnsuccessfulTransactionResponse = &bankpb.TransactionResponse{}

// NoOperation is the request returned when no operation is needed
var NoOperation = &bankpb.TransactionRequest{}

// BallotNumber Utilities

// ballotNumberIsHigherOrEqual checks if current >= new
func ballotNumberIsHigherOrEqual(current *paxospb.BallotNumber, new *paxospb.BallotNumber) bool {
	if new.N == current.N {
		return new.NodeID >= current.NodeID
	}
	return new.N >= current.N
}

// ballotNumberIsHigher checks if current > new
func ballotNumberIsHigher(current *paxospb.BallotNumber, new *paxospb.BallotNumber) bool {
	if new.N == current.N {
		return new.NodeID > current.NodeID
	}
	return new.N > current.N
}

// Timer Utilities

// RandomTimeout returns a random timeout between min and max
func RandomTimeout(min time.Duration, max time.Duration) (time.Duration, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(max.Milliseconds()-min.Milliseconds()))
	return time.Duration(n.Int64()+min.Milliseconds()) * time.Millisecond, err
}

// Message Utilities

// aggregateAckMessages aggregates the accepted messages from all ack messages
func aggregateAckMessages(newBallotNumber *paxospb.BallotNumber, ackMessages []*paxospb.AckMessage) (int64, []*paxospb.AcceptMessage) {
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
			if msg, exists := acceptedMessagesMap[sequenceNum]; !exists || ballotNumberIsHigher(msg.B, acceptedMessage.B) {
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
				Message:     NoOperation,
			}
		}
	}
	return highestCheckpointedSequenceNum, sortedAcceptMessages
}
