package utils

import (
	"encoding/hex"
	"fmt"
	"strings"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

func FormattedLoggingString(t any) string {
	switch v := t.(type) {
	case *paxospb.PrepareMessage:
		return prepareMessageString(v)
	case *paxospb.AckMessage:
		return ackMessageString(v, false)
	case *paxospb.AcceptMessage:
		return acceptMessageString(v)
	case *paxospb.AcceptedMessage:
		return acceptedMessageString(v)
	case *paxospb.CommitMessage:
		return commitMessageString(v)
	case *paxospb.NewViewMessage:
		return newViewMessageString(v, false)
	case *paxospb.CheckpointMessage:
		return checkpointMessageString(v)
	case *bankpb.TransactionRequest:
		return transactionRequestString(v)
	case *bankpb.TransactionResponse:
		return transactionResponseString(v)
	case *paxospb.CatchupRequestMessage:
		return catchupRequestMessageString(v)
	case *paxospb.CatchupMessage:
		return catchupMessageString(v, false)
	case *paxospb.GetCheckpointMessage:
		return getCheckpointMessageString(v)
	case *paxospb.Checkpoint:
		return checkpointString(v)
	case *bankpb.Transaction:
		return transactionString(v)
	case *cpb.BallotNumber:
		return ballotNumberString(v)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func LoggingString(t any) string {
	switch v := t.(type) {
	case *paxospb.PrepareMessage:
		return prepareMessageString(v)
	case *paxospb.AckMessage:
		return ackMessageString(v, true)
	case *paxospb.AcceptMessage:
		return acceptMessageString(v)
	case *paxospb.AcceptedMessage:
		return acceptedMessageString(v)
	case *paxospb.CommitMessage:
		return commitMessageString(v)
	case *paxospb.NewViewMessage:
		return newViewMessageString(v, true)
	case *paxospb.CheckpointMessage:
		return checkpointMessageString(v)
	case *bankpb.TransactionRequest:
		return transactionRequestString(v)
	case *bankpb.TransactionResponse:
		return transactionResponseString(v)
	case *paxospb.CatchupRequestMessage:
		return catchupRequestMessageString(v)
	case *paxospb.CatchupMessage:
		return catchupMessageString(v, true)
	case *paxospb.GetCheckpointMessage:
		return getCheckpointMessageString(v)
	case *paxospb.Checkpoint:
		return checkpointString(v)
	case *bankpb.Transaction:
		return transactionString(v)
	case *cpb.BallotNumber:
		return ballotNumberString(v)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func prepareMessageString(x *paxospb.PrepareMessage) string {
	return fmt.Sprintf("<PREPARE, %s>", ballotNumberString(x.B))
}

func ackMessageString(x *paxospb.AckMessage, short bool) string {
	acceptedMessageStringSlice := make([]string, 0)
	for _, acceptedMessage := range x.AcceptLog {
		if short {
			acceptedMessageStringSlice = append(acceptedMessageStringSlice, fmt.Sprintf("A%d", acceptedMessage.SequenceNum))
		} else {
			acceptedMessageStringSlice = append(acceptedMessageStringSlice, acceptedMessageString(acceptedMessage))
		}
	}
	acceptedMessageString := "{}"
	if len(acceptedMessageStringSlice) > 0 {
		acceptedMessageString = "{\n\t" + strings.Join(acceptedMessageStringSlice, ",\n\t") + "\n}"
	}
	if short {
		acceptedMessageString = strings.Join(acceptedMessageStringSlice, ", ")
	}
	return fmt.Sprintf("<ACK, %s, %s>", ballotNumberString(x.B), acceptedMessageString)
}

func acceptMessageString(x *paxospb.AcceptMessage) string {
	return fmt.Sprintf("<ACCEPT, %s, %d, %s, %s>", ballotNumberString(x.B), x.SequenceNum, x.Phase.String(), transactionRequestString(x.Message))
}

func acceptedMessageString(x *paxospb.AcceptedMessage) string {
	return fmt.Sprintf("<ACCEPTED, %s, %d, %s, %s, %s>", ballotNumberString(x.B), x.SequenceNum, x.Phase.String(), transactionRequestString(x.Message), x.NodeID)
}

func commitMessageString(x *paxospb.CommitMessage) string {
	return fmt.Sprintf("<COMMIT, %s, %d, %s, %s>", ballotNumberString(x.B), x.SequenceNum, x.Phase.String(), transactionRequestString(x.Message))
}

func newViewMessageString(x *paxospb.NewViewMessage, short bool) string {
	acceptMessageStringSlice := make([]string, 0)
	for _, acceptMessage := range x.AcceptLog {
		if short {
			acceptMessageStringSlice = append(acceptMessageStringSlice, fmt.Sprintf("A%d", acceptMessage.SequenceNum))
		} else {
			acceptMessageStringSlice = append(acceptMessageStringSlice, acceptMessageString(acceptMessage))
		}
	}
	acceptMessageString := "{}"
	if len(acceptMessageStringSlice) > 0 {
		acceptMessageString = "{\n\t" + strings.Join(acceptMessageStringSlice, ",\n\t") + "\n}"
	}
	if short {
		acceptMessageString = strings.Join(acceptMessageStringSlice, ", ")
	}
	return fmt.Sprintf("<NEWVIEW, %s, %d, %s>", ballotNumberString(x.B), x.SequenceNum, acceptMessageString)
}

func checkpointMessageString(x *paxospb.CheckpointMessage) string {
	return fmt.Sprintf("<CHECKPOINT, %d, %s>", x.SequenceNum, hex.EncodeToString(x.Digest))
}

func getCheckpointMessageString(x *paxospb.GetCheckpointMessage) string {
	return fmt.Sprintf("<GETCHECKPOINT, %d, %s>", x.SequenceNum, x.NodeID)
}

func checkpointString(x *paxospb.Checkpoint) string {
	return fmt.Sprintf("<%d, %s, %v>", x.SequenceNum, hex.EncodeToString(x.Digest), x.Snapshot)
}

func transactionRequestString(x *bankpb.TransactionRequest) string {
	if x == nil {
		return "<REQUEST, nil>"
	}
	return fmt.Sprintf("<REQUEST, %s, %d, %d>", transactionString(x.Transaction), x.Timestamp, x.Sender)
}

func transactionResponseString(x *bankpb.TransactionResponse) string {
	if x == nil {
		return "<REPLY, nil>"
	}
	return fmt.Sprintf("<REPLY, %s, %d, %d, %d>", ballotNumberString(x.B), x.Timestamp, x.Sender, x.Result)
	// return fmt.Sprintf("<REPLY, %s, %d, %d, %d>", x.NodeID, x.Timestamp, x.Sender, x.Result)
}

func catchupRequestMessageString(x *paxospb.CatchupRequestMessage) string {
	return fmt.Sprintf("<CATCHUPREQUEST, %d, %s>", x.SequenceNum, x.NodeID)
}

func catchupMessageString(x *paxospb.CatchupMessage, short bool) string {
	checkpointMessageString := "nil"
	if x.Checkpoint != nil {
		checkpointMessageString = checkpointString(x.Checkpoint)
	}
	commitMessageStringSlice := make([]string, 0)
	for _, commitMessage := range x.CommitLog {
		if short {
			commitMessageStringSlice = append(commitMessageStringSlice, fmt.Sprintf("C%d", commitMessage.SequenceNum))
		} else {
			commitMessageStringSlice = append(commitMessageStringSlice, commitMessageString(commitMessage))
		}
	}
	commitMessageString := "{}"
	if len(commitMessageStringSlice) > 0 {
		commitMessageString = "{\n\t" + strings.Join(commitMessageStringSlice, ",\n\t") + "\n}"
	}
	if short {
		commitMessageString = strings.Join(commitMessageStringSlice, ", ")
	}

	return fmt.Sprintf("<CATCHUP, %s, %s, %s>", ballotNumberString(x.B), checkpointMessageString, commitMessageString)
}

func ballotNumberString(x *cpb.BallotNumber) string {
	if x == nil {
		return "<0, nil>"
	}
	return fmt.Sprintf("<%d, %s>", x.N, x.NodeID)
}

func transactionString(x *bankpb.Transaction) string {
	switch x.Type {
	case bankpb.Type_TYPE_SEND:
		return fmt.Sprintf("(%d, %d, %d)", x.Sender, x.Receiver, x.Amount)
	case bankpb.Type_TYPE_READ:
		return fmt.Sprintf("(%d)", x.Sender)
	case bankpb.Type_TYPE_NOOP:
		return "(noop)"
	default:
		return "(unknown)"
	}
}
