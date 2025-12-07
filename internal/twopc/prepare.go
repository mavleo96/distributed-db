package twopc

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	log "github.com/sirupsen/logrus"
)

const twoPCTimeout = 200 * time.Millisecond
const twoPCRetryTimeout = 50 * time.Millisecond
const twoPCMaxRetries = 3

func (s *TwoPCServer) InitiatePreparePhaseRequest(ctx context.Context, req *bankpb.TransactionRequest, clusterID string) (twopcpb.ResponseType, error) {
	reqMessage := &twopcpb.TwoPCPrepareMessage{
		Transaction: req.Transaction,
		Message:     req,
		NodeID:      s.id,
	}
	responseCh := make(chan twopcpb.ResponseType)
	go func() {
		resp, err := s.RetryPreparePhaseRequest(ctx, reqMessage, clusterID)
		if err != nil {
			log.Warnf("[TwoPCInitiatePreparePhaseRequest] Error retrying prepare phase request: %s", err)
		} else {
			log.Infof("[TwoPCInitiatePreparePhaseRequest] Prepare response: %s", utils.LoggingString(resp))
		}
		responseCh <- resp
		close(responseCh)
	}()

	select {
	case <-time.After(twoPCTimeout):
		log.Warnf("[TwoPCInitiatePreparePhaseRequest] Prepare timeout")
		return twopcpb.ResponseType_RESP_NULL, errors.New("timeout")
	case resp := <-responseCh:
		return resp, nil
	}
}

func (s *TwoPCServer) RetryPreparePhaseRequest(ctx context.Context, req *twopcpb.TwoPCPrepareMessage, clusterID string) (twopcpb.ResponseType, error) {
retryLoop:
	for attempt := 1; attempt <= twoPCMaxRetries; attempt++ {
		responseCh := make(chan *twopcpb.TwoPCPrepareResponse, 1)
		wg := sync.WaitGroup{}
		if attempt == 1 {
			wg.Add(1)
			go func(node *models.Node) {
				defer wg.Done()
				resp, err := node.TwoPCClient.PreparePhaseRequest(ctx, req)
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
					resp, err := node.TwoPCClient.PreparePhaseRequest(ctx, req)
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

		select {
		case <-ctx.Done():
			return twopcpb.ResponseType_RESP_NULL, ctx.Err()
		case <-time.After(twoPCRetryTimeout):
			continue retryLoop
		case resp, ok := <-responseCh:
			if !ok {
				continue retryLoop
			}
			// Update leader
			if resp.NodeID != s.peerClusterTracker.GetLeader(clusterID).ID {
				log.Infof("[TwoPCRetryPreparePhaseRequest] Updated leader of cluster %s to %s", clusterID, resp.NodeID)
				s.peerClusterTracker.SetLeader(clusterID, resp.NodeID)
			}
			return resp.Response, nil
		}
	}
	return twopcpb.ResponseType_RESP_NULL, errors.New("max retries reached")
}

func (s *TwoPCServer) PreparePhaseRequest(ctx context.Context, req *twopcpb.TwoPCPrepareMessage) (*twopcpb.TwoPCPrepareResponse, error) {
	log.Infof("[TwoPCPreparePhaseRequest] Handling prepare request: %s", utils.LoggingString(req.Message))
	err := s.paxosServer.HandleTransactionRequest(req.Message, paxospb.PhaseType_PHASE_PREPARE)
	var response twopcpb.ResponseType
	if err != nil {
		response = twopcpb.ResponseType_RESP_ABORT
	} else {
		response = twopcpb.ResponseType_RESP_PREPARED
	}

	return &twopcpb.TwoPCPrepareResponse{
		Response:    response,
		Transaction: req.Message.Transaction,
		Message:     req.Message,
		NodeID:      s.id,
	}, nil
}
