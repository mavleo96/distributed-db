package logger

import (
	"sync"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
)

// Logger is the logger for the server
type Logger struct {
	mutex                          sync.RWMutex
	sentPrepareMessages            []*paxospb.PrepareMessage
	receivedPrepareMessages        []*paxospb.PrepareMessage
	sentAckMessages                []*paxospb.AckMessage
	receivedAckMessages            []*paxospb.AckMessage
	sentAcceptMessages             []*paxospb.AcceptMessage
	receivedAcceptMessages         []*paxospb.AcceptMessage
	sentAcceptedMessages           []*paxospb.AcceptedMessage
	receivedAcceptedMessages       []*paxospb.AcceptedMessage
	sentCommitMessages             []*paxospb.CommitMessage
	receivedCommitMessages         []*paxospb.CommitMessage
	sentNewViewMessages            []*paxospb.NewViewMessage
	receivedNewViewMessages        []*paxospb.NewViewMessage
	sentCheckpointMessages         []*paxospb.CheckpointMessage
	receivedCheckpointMessages     []*paxospb.CheckpointMessage
	sentCatchupRequestMessages     []*paxospb.CatchupRequestMessage
	receivedCatchupRequestMessages []*paxospb.CatchupRequestMessage
	sentCatchupMessages            []*paxospb.CatchupMessage
	receivedCatchupMessages        []*paxospb.CatchupMessage
	sentGetCheckpointMessages      []*paxospb.GetCheckpointMessage
	receivedGetCheckpointMessages  []*paxospb.GetCheckpointMessage
	sentCheckpoint                 []*paxospb.Checkpoint
	receivedCheckpoint             []*paxospb.Checkpoint
	receivedTransactionRequests    []*bankpb.TransactionRequest
	forwardedTransactionRequests   []*bankpb.TransactionRequest
	sentTransactionResponses       []*bankpb.TransactionResponse
}

// AddSentPrepareMessage adds a sent prepare message to the logger
func (l *Logger) AddSentPrepareMessage(message *paxospb.PrepareMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentPrepareMessages = append(l.sentPrepareMessages, message)
}

// GetSentPrepareMessages returns the sent prepare messages
func (l *Logger) GetSentPrepareMessages() []*paxospb.PrepareMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentPrepareMessages
}

// AddReceivedPrepareMessage adds a received prepare message to the logger
func (l *Logger) AddReceivedPrepareMessage(message *paxospb.PrepareMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedPrepareMessages = append(l.receivedPrepareMessages, message)
}

// GetReceivedPrepareMessages returns the received prepare messages
func (l *Logger) GetReceivedPrepareMessages() []*paxospb.PrepareMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedPrepareMessages
}

// AddSentAckMessage adds a sent ack message to the logger
func (l *Logger) AddSentAckMessage(message *paxospb.AckMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentAckMessages = append(l.sentAckMessages, message)
}

// GetSentAckMessages returns the sent ack messages
func (l *Logger) GetSentAckMessages() []*paxospb.AckMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentAckMessages
}

// AddReceivedAckMessage adds a received ack message to the logger
func (l *Logger) AddReceivedAckMessage(message *paxospb.AckMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedAckMessages = append(l.receivedAckMessages, message)
}

// GetReceivedAckMessages returns the received ack messages
func (l *Logger) GetReceivedAckMessages() []*paxospb.AckMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedAckMessages
}

// AddSentAcceptMessage adds a sent accept message to the logger
func (l *Logger) AddSentAcceptMessage(message *paxospb.AcceptMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentAcceptMessages = append(l.sentAcceptMessages, message)
}

// GetSentAcceptMessages returns the sent accept messages
func (l *Logger) GetSentAcceptMessages() []*paxospb.AcceptMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentAcceptMessages
}

// AddReceivedAcceptMessage adds a received accept message to the logger
func (l *Logger) AddReceivedAcceptMessage(message *paxospb.AcceptMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedAcceptMessages = append(l.receivedAcceptMessages, message)
}

// GetReceivedAcceptMessages returns the received accept messages
func (l *Logger) GetReceivedAcceptMessages() []*paxospb.AcceptMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedAcceptMessages
}

// AddSentAcceptedMessage adds a sent accepted message to the logger
func (l *Logger) AddSentAcceptedMessage(message *paxospb.AcceptedMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentAcceptedMessages = append(l.sentAcceptedMessages, message)
}

// GetSentAcceptedMessages returns the sent accepted messages
func (l *Logger) GetSentAcceptedMessages() []*paxospb.AcceptedMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentAcceptedMessages
}

// AddReceivedAcceptedMessage adds a received accepted message to the logger
func (l *Logger) AddReceivedAcceptedMessage(message *paxospb.AcceptedMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedAcceptedMessages = append(l.receivedAcceptedMessages, message)
}

// GetReceivedAcceptedMessages returns the received accepted messages
func (l *Logger) GetReceivedAcceptedMessages() []*paxospb.AcceptedMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedAcceptedMessages
}

// AddSentCommitMessage adds a sent commit message to the logger
func (l *Logger) AddSentCommitMessage(message *paxospb.CommitMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentCommitMessages = append(l.sentCommitMessages, message)
}

// GetSentCommitMessages returns the sent commit messages
func (l *Logger) GetSentCommitMessages() []*paxospb.CommitMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentCommitMessages
}

// AddReceivedCommitMessage adds a received commit message to the logger
func (l *Logger) AddReceivedCommitMessage(message *paxospb.CommitMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedCommitMessages = append(l.receivedCommitMessages, message)
}

// GetReceivedCommitMessages returns the received commit messages
func (l *Logger) GetReceivedCommitMessages() []*paxospb.CommitMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedCommitMessages
}

// AddSentNewViewMessage adds a sent new view message to the logger
func (l *Logger) AddSentNewViewMessage(message *paxospb.NewViewMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentNewViewMessages = append(l.sentNewViewMessages, message)
}

// GetSentNewViewMessages returns the sent new view messages
func (l *Logger) GetSentNewViewMessages() []*paxospb.NewViewMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentNewViewMessages
}

// AddReceivedNewViewMessage adds a received new view message to the logger
func (l *Logger) AddReceivedNewViewMessage(message *paxospb.NewViewMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedNewViewMessages = append(l.receivedNewViewMessages, message)
}

// GetReceivedNewViewMessages returns the received new view messages
func (l *Logger) GetReceivedNewViewMessages() []*paxospb.NewViewMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedNewViewMessages
}

// AddSentCheckpointMessage adds a sent checkpoint message to the logger
func (l *Logger) AddSentCheckpointMessage(message *paxospb.CheckpointMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentCheckpointMessages = append(l.sentCheckpointMessages, message)
}

// GetSentCheckpointMessages returns the sent checkpoint messages
func (l *Logger) GetSentCheckpointMessages() []*paxospb.CheckpointMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentCheckpointMessages
}

// AddReceivedCheckpointMessage adds a received checkpoint message to the logger
func (l *Logger) AddReceivedCheckpointMessage(message *paxospb.CheckpointMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedCheckpointMessages = append(l.receivedCheckpointMessages, message)
}

// GetReceivedCheckpointMessages returns the received checkpoint messages
func (l *Logger) GetReceivedCheckpointMessages() []*paxospb.CheckpointMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedCheckpointMessages
}

// AddSentCatchupRequestMessage adds a sent catchup request message to the logger
func (l *Logger) AddSentCatchupRequestMessage(message *paxospb.CatchupRequestMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentCatchupRequestMessages = append(l.sentCatchupRequestMessages, message)
}

// GetSentCatchupRequestMessages returns the sent catchup request messages
func (l *Logger) GetSentCatchupRequestMessages() []*paxospb.CatchupRequestMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentCatchupRequestMessages
}

// AddReceivedCatchupRequestMessage adds a received catchup request message to the logger
func (l *Logger) AddReceivedCatchupRequestMessage(message *paxospb.CatchupRequestMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedCatchupRequestMessages = append(l.receivedCatchupRequestMessages, message)
}

// GetReceivedCatchupRequestMessages returns the received catchup request messages
func (l *Logger) GetReceivedCatchupRequestMessages() []*paxospb.CatchupRequestMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedCatchupRequestMessages
}

// AddSentCatchupMessage adds a sent catchup message to the logger
func (l *Logger) AddSentCatchupMessage(message *paxospb.CatchupMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentCatchupMessages = append(l.sentCatchupMessages, message)
}

// GetSentCatchupMessages returns the sent catchup messages
func (l *Logger) GetSentCatchupMessages() []*paxospb.CatchupMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentCatchupMessages
}

// AddReceivedCatchupMessage adds a received catchup message to the logger
func (l *Logger) AddReceivedCatchupMessage(message *paxospb.CatchupMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedCatchupMessages = append(l.receivedCatchupMessages, message)
}

// GetReceivedCatchupMessages returns the received catchup messages
func (l *Logger) GetReceivedCatchupMessages() []*paxospb.CatchupMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedCatchupMessages
}

// AddSentGetCheckpointMessage adds a sent get checkpoint message to the logger
func (l *Logger) AddSentGetCheckpointMessage(message *paxospb.GetCheckpointMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentGetCheckpointMessages = append(l.sentGetCheckpointMessages, message)
}

// GetSentGetCheckpointMessages returns the sent get checkpoint messages
func (l *Logger) GetSentGetCheckpointMessages() []*paxospb.GetCheckpointMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentGetCheckpointMessages
}

// AddReceivedGetCheckpointMessage adds a received get checkpoint message to the logger
func (l *Logger) AddReceivedGetCheckpointMessage(message *paxospb.GetCheckpointMessage) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedGetCheckpointMessages = append(l.receivedGetCheckpointMessages, message)
}

// GetReceivedGetCheckpointMessages returns the received get checkpoint messages
func (l *Logger) GetReceivedGetCheckpointMessages() []*paxospb.GetCheckpointMessage {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedGetCheckpointMessages
}

// AddSentCheckpoint adds a sent checkpoint to the logger
func (l *Logger) AddSentCheckpoint(message *paxospb.Checkpoint) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentCheckpoint = append(l.sentCheckpoint, message)
}

// GetSentCheckpoint returns the sent checkpoint
func (l *Logger) GetSentCheckpoint() []*paxospb.Checkpoint {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentCheckpoint
}

// AddReceivedCheckpoint adds a received checkpoint to the logger
func (l *Logger) AddReceivedCheckpoint(message *paxospb.Checkpoint) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedCheckpoint = append(l.receivedCheckpoint, message)
}

// GetReceivedCheckpoint returns the received checkpoint
func (l *Logger) GetReceivedCheckpoint() []*paxospb.Checkpoint {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedCheckpoint
}

// AddReceivedTransactionRequest adds a received transaction request to the logger
func (l *Logger) AddReceivedTransactionRequest(message *bankpb.TransactionRequest) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.receivedTransactionRequests = append(l.receivedTransactionRequests, message)
}

// GetReceivedTransactionRequests returns the received transaction requests
func (l *Logger) GetReceivedTransactionRequests() []*bankpb.TransactionRequest {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.receivedTransactionRequests
}

// AddForwardedTransactionRequest adds a forwarded transaction request to the logger
func (l *Logger) AddForwardedTransactionRequest(message *bankpb.TransactionRequest) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.forwardedTransactionRequests = append(l.forwardedTransactionRequests, message)
}

// GetForwardedTransactionRequests returns the forwarded transaction requests
func (l *Logger) GetForwardedTransactionRequests() []*bankpb.TransactionRequest {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.forwardedTransactionRequests
}

// AddSentTransactionResponse adds a sent transaction response to the logger
func (l *Logger) AddSentTransactionResponse(message *bankpb.TransactionResponse) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentTransactionResponses = append(l.sentTransactionResponses, message)
}

// GetSentTransactionResponses returns the sent transaction responses
func (l *Logger) GetSentTransactionResponses() []*bankpb.TransactionResponse {
	l.mutex.RLock()
	defer l.mutex.RUnlock()
	return l.sentTransactionResponses
}

// Reset resets the logger
func (l *Logger) Reset() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sentPrepareMessages = make([]*paxospb.PrepareMessage, 0)
	l.receivedPrepareMessages = make([]*paxospb.PrepareMessage, 0)
	l.sentAckMessages = make([]*paxospb.AckMessage, 0)
	l.receivedAckMessages = make([]*paxospb.AckMessage, 0)
	l.sentAcceptMessages = make([]*paxospb.AcceptMessage, 0)
	l.receivedAcceptMessages = make([]*paxospb.AcceptMessage, 0)
	l.sentAcceptedMessages = make([]*paxospb.AcceptedMessage, 0)
	l.receivedAcceptedMessages = make([]*paxospb.AcceptedMessage, 0)
	l.sentCommitMessages = make([]*paxospb.CommitMessage, 0)
	l.receivedCommitMessages = make([]*paxospb.CommitMessage, 0)
	l.sentNewViewMessages = make([]*paxospb.NewViewMessage, 0)
	l.receivedNewViewMessages = make([]*paxospb.NewViewMessage, 0)
	l.sentCheckpointMessages = make([]*paxospb.CheckpointMessage, 0)
	l.receivedCheckpointMessages = make([]*paxospb.CheckpointMessage, 0)
	l.receivedTransactionRequests = make([]*bankpb.TransactionRequest, 0)
	l.forwardedTransactionRequests = make([]*bankpb.TransactionRequest, 0)
	l.sentTransactionResponses = make([]*bankpb.TransactionResponse, 0)
}

// CreateLogger creates a new logger
func CreateLogger() *Logger {
	return &Logger{
		mutex:                        sync.RWMutex{},
		sentPrepareMessages:          make([]*paxospb.PrepareMessage, 0),
		receivedPrepareMessages:      make([]*paxospb.PrepareMessage, 0),
		sentAckMessages:              make([]*paxospb.AckMessage, 0),
		receivedAckMessages:          make([]*paxospb.AckMessage, 0),
		sentAcceptMessages:           make([]*paxospb.AcceptMessage, 0),
		receivedAcceptMessages:       make([]*paxospb.AcceptMessage, 0),
		sentAcceptedMessages:         make([]*paxospb.AcceptedMessage, 0),
		receivedAcceptedMessages:     make([]*paxospb.AcceptedMessage, 0),
		sentCommitMessages:           make([]*paxospb.CommitMessage, 0),
		receivedCommitMessages:       make([]*paxospb.CommitMessage, 0),
		sentNewViewMessages:          make([]*paxospb.NewViewMessage, 0),
		receivedNewViewMessages:      make([]*paxospb.NewViewMessage, 0),
		sentCheckpointMessages:       make([]*paxospb.CheckpointMessage, 0),
		receivedCheckpointMessages:   make([]*paxospb.CheckpointMessage, 0),
		receivedTransactionRequests:  make([]*bankpb.TransactionRequest, 0),
		forwardedTransactionRequests: make([]*bankpb.TransactionRequest, 0),
		sentTransactionResponses:     make([]*bankpb.TransactionResponse, 0),
	}
}
