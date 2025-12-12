package twopc

import (
	"context"
	"errors"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InitiateCommitPhaseRequest initiates the commit phase request
func (s *TwoPCServer) InitiateCommitPhaseRequest(ctx context.Context, req *bankpb.TransactionRequest, resp twopcpb.ResponseType, clusterID string) (bool, error) {
	reqMessage := &twopcpb.TwoPCCommitMessage{
		Transaction: req.Transaction,
		Message:     req,
		Response:    resp,
		NodeID:      s.id,
	}

	responseCh := make(chan bool, 1)
	go func() {
		err := s.RetryCommitPhaseRequest(ctx, reqMessage, clusterID)
		if err != nil {
			log.Warnf("[TwoPCInitiateCommitPhaseRequest] Error retrying commit phase request: %s", err)
		} else {
			log.Infof("[TwoPCInitiateCommitPhaseRequest] Commit response: true")
		}
		responseCh <- true
		close(responseCh)
	}()

	// select {
	// case <-time.After(twoPCTimeout):
	// 	return false, errors.New("timeout")
	// case resp, ok := <-responseCh:
	_, ok := <-responseCh
	if !ok {
		return false, errors.New("channel closed")
	}
	return true, nil
}

// RetryCommitPhaseRequest retries the commit phase request
func (s *TwoPCServer) RetryCommitPhaseRequest(ctx context.Context, req *twopcpb.TwoPCCommitMessage, clusterID string) error {
retryLoop:
	for attempt := 1; attempt <= twoPCMaxRetries; attempt++ {
		responseCh := make(chan *twopcpb.TwoPCAckMessage, 1)
		wg := sync.WaitGroup{}
		if attempt == 1 {
			wg.Add(1)
			go func(node *models.Node) {
				defer wg.Done()
				resp, err := node.TwoPCClient.CommitPhaseRequest(ctx, req)
				if err != nil {
					return
				}
				responseCh <- resp
			}(s.peerClusterTracker.GetLeader(clusterID))
		} else {
			for _, node := range s.peerClusterTracker.GetNodes(clusterID) {
				wg.Add(1)
				go func(node *models.Node) {
					defer wg.Done()
					resp, err := node.TwoPCClient.CommitPhaseRequest(ctx, req)
					if err != nil {
						return
					}
					responseCh <- resp
				}(node)
			}
		}
		go func() {
			wg.Wait()
			close(responseCh)
		}()

		// select {
		// case <-time.After(twoPCTimeout):
		// 	continue retryLoop
		// case resp, ok := <-responseCh:
		resp, ok := <-responseCh
		if !ok {
			continue retryLoop
		}

		// Update leader
		if resp.NodeID != s.peerClusterTracker.GetLeader(clusterID).ID {
			log.Infof("[TwoPCRetryCommitPhaseRequest] Updated leader of cluster %s to %s", clusterID, resp.NodeID)
			s.peerClusterTracker.SetLeader(clusterID, resp.NodeID)
		}

		return nil
		// }
	}
	return errors.New("max retries reached")
}

// CommitPhaseRequest handles the commit phase request
func (s *TwoPCServer) CommitPhaseRequest(ctx context.Context, req *twopcpb.TwoPCCommitMessage) (*twopcpb.TwoPCAckMessage, error) {
	// Check if node is alive
	if !s.config.GetAlive() {
		log.Warnf("[TwoPCCommitPhaseRequest] Node %s is not alive", s.id)
		return nil, status.Errorf(codes.Unavailable, "not alive")
	}
	// Check if self is the leader
	if !s.paxosServer.IsLeader() {
		log.Warnf("[TwoPCCommitPhaseRequest] Node %s is not leader", s.id)
		return nil, status.Errorf(codes.Unavailable, "not leader")
	}

	log.Infof("[TwoPCCommitPhaseRequest] Handling commit request: %s", utils.LoggingString(req.Message))
	var err error
	if req.Response == twopcpb.ResponseType_RESP_COMMIT {
		err = s.paxosServer.HandleTransactionRequest(req.Message, paxospb.PhaseType_PHASE_COMMIT)
	} else {
		err = s.paxosServer.HandleTransactionRequest(req.Message, paxospb.PhaseType_PHASE_ABORT)
	}

	if err != nil {
		return nil, err
	}

	return &twopcpb.TwoPCAckMessage{
		NodeID: s.id,
	}, nil
}
