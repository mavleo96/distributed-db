package paxos

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InitiateCatchupHandler is the handler for the catch up
func (s *PaxosServer) InitiateCatchupHandler() {
	maxSequenceNum := s.executor.GetLastExecutedSequenceNum()
	catchupMessage, err := s.SendCatchUpRequest(maxSequenceNum)
	log.Infof("[InitiateCatchupHandler] Got catch up message from leader: %s", catchupMessage.String())
	if err != nil {
		log.Warnf("[InitiateCatchupHandler] Failed to send catch up request: %v", err)
		return
	}
	if !s.phaseManager.HandleBallotNumber(catchupMessage.B) {
		log.Warnf("[InitiateCatchupHandler] Failed to check and update phase for ballot number %s", utils.LoggingString(catchupMessage.B))
		return
	}
	log.Infof("[InitiateCatchupHandler] Received catch up message from leader %s: %v, msg: %s", catchupMessage.B.NodeID, catchupMessage.B, catchupMessage.String())

	// Install checkpoint if not nil
	checkpoint := catchupMessage.Checkpoint
	if checkpoint != nil {
		log.Infof("[InitiateCatchupHandler] Installing checkpoint for sequence number %d, %s", checkpoint.SequenceNum, checkpoint.String())
		s.executor.AddCheckpoint(checkpoint.SequenceNum, checkpoint.Snapshot)

		signalCh := make(chan struct{}, 1)
		checkpointInstallRequest := executor.CheckpointInstallRequest{
			SequenceNum: checkpoint.SequenceNum,
			SignalCh:    signalCh,
		}
		s.executor.GetInstallCheckpointChannel() <- checkpointInstallRequest
		<-signalCh
		s.checkpointer.Purge(checkpoint.SequenceNum)
	}

	// Handle commit log
	for _, record := range catchupMessage.CommitLog {
		go s.acceptor.CommitRequestHandler(record)
	}
	log.Infof("[InitiateCatchupHandler] Finished catching up")
}

// SendCatchUpRequest sends a catch up request to the leader
func (s *PaxosServer) SendCatchUpRequest(sequenceNum int64) (*paxospb.CatchupMessage, error) {
	catchupRequest := &paxospb.CatchupRequestMessage{NodeID: s.ID, SequenceNum: sequenceNum}

	// Logger: Add sent catchup request message
	s.logger.AddSentCatchupRequestMessage(catchupRequest)

	// Multicast catch up request to all peers except self
	responseChan := make(chan *paxospb.CatchupMessage, len(s.peers))
	wg := sync.WaitGroup{}
	for _, peer := range s.peers {
		wg.Add(1)
		go func(peer *models.Node) {
			defer wg.Done()
			catchupMessage, err := peer.PaxosClient.CatchupRequest(context.Background(), catchupRequest)
			if err != nil || catchupMessage == nil {
				return
			}
			responseChan <- catchupMessage
		}(peer)
	}
	go func() {
		wg.Wait()
		close(responseChan)
	}()

	// Wait for response and return the catch up message
	catchupMessage, ok := <-responseChan
	if !ok {
		log.Warnf("[SendCatchUpRequest] Failed to get catch up message from leader")
		return nil, status.Errorf(codes.Unavailable, "failed to get catch up message from leader")
	}
	log.Infof("[SendCatchUpRequest] Received catch up message from leader: %s", catchupMessage.String())

	// Logger: Add received catchup message
	s.logger.AddReceivedCatchupMessage(catchupMessage)

	return catchupMessage, nil
}

// SendGetCheckpointRequest multicasts a request to get missing checkpoints
func (s *PaxosServer) SendGetCheckpointRequest(sequenceNum int64) (*paxospb.Checkpoint, error) {
	getCheckpointRequest := &paxospb.GetCheckpointMessage{SequenceNum: sequenceNum, NodeID: s.ID}

	// Logger: Add sent get checkpoint request message
	s.logger.AddSentGetCheckpointMessage(getCheckpointRequest)

	// Multicast get checkpoint request to all peers
	responseChan := make(chan *paxospb.Checkpoint, len(s.peers))
	wg := sync.WaitGroup{}
	for _, peer := range s.peers {
		wg.Add(1)
		go func(peer *models.Node) {
			defer wg.Done()
			checkpoint, err := peer.PaxosClient.GetCheckpoint(context.Background(), getCheckpointRequest)
			if err != nil || checkpoint == nil {
				return
			}
			responseChan <- checkpoint
		}(peer)
	}
	go func() {
		wg.Wait()
		close(responseChan)
	}()

	// Wait for response and return the checkpoint
	checkpoint, ok := <-responseChan
	if !ok {
		log.Warnf("[SendGetCheckpointRequest] Failed to get checkpoint")
		return nil, status.Errorf(codes.Unavailable, "failed to get checkpoint from any node")
	}

	// Logger: Add received get checkpoint message
	s.logger.AddReceivedCheckpoint(checkpoint)

	return checkpoint, nil
}
