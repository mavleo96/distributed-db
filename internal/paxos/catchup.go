package paxos

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
			catchupMessage, err := (*peer.PaxosClient).CatchupRequest(context.Background(), catchupRequest)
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

	// Logger: Add received catchup message
	s.logger.AddReceivedCatchupMessage(catchupMessage)

	return catchupMessage, nil
}

// CatchupRoutine is the main routine for the catch up
func (s *PaxosServer) CatchupRoutine() {
	maxSequenceNum := s.state.MaxSequenceNum()
	catchupMessage, err := s.SendCatchUpRequest(maxSequenceNum)
	if err != nil {
		log.Warn(err)
		return
	}

	log.Infof("[CatchupRoutine] Received catch up message from leader %s: %v, msg: %s", catchupMessage.B.NodeID, catchupMessage.B, catchupMessage.String())
	s.state.SetLeader(catchupMessage.B.NodeID)
	s.state.SetBallotNumber(catchupMessage.B)

	// Install checkpoint if not nil
	checkpoint := catchupMessage.Checkpoint
	if checkpoint != nil {
		log.Infof("[CatchupRoutine] Installing checkpoint for sequence number %d, %s", checkpoint.SequenceNum, checkpoint.String())
		s.executor.checkpointer.AddCheckpoint(checkpoint.SequenceNum, checkpoint.Snapshot)
		s.executor.installCheckpointCh <- checkpoint.SequenceNum
	}

	for _, record := range catchupMessage.CommitLog {
		s.acceptor.CommitRequestHandler(record)
	}
}
