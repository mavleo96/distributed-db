package bank

import (
	"context"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ForwardRequest handles the forward request and forwards it to the leader
func (s *BankServer) ForwardRequest(ctx context.Context, req *bankpb.TransactionRequest) (*emptypb.Empty, error) {
	if !s.config.GetAlive() {
		log.Warnf("[ForwardRequest] Node %s is not alive", s.ID)
		return nil, status.Errorf(codes.Unavailable, "node not alive")
	}

	// Ignore if not leader
	if !s.PaxosServer.IsLeader() {
		log.Warnf("[ForwardRequest] Node %s is not leader", s.ID)
		return nil, status.Errorf(codes.Unavailable, "not leader")
	}

	// Ignore if timestamp is already processed
	// timestamp, _ := s.dedupTable.GetLastResult(req.Sender)
	// if timestamp != 0 && req.Timestamp <= timestamp {
	_, executed := s.PaxosServer.GetDedupTable().GetResult(req.Sender, req.Timestamp)
	if executed {
		log.Infof("[ForwardRequest] Ignored %s since timestamp is already processed", utils.LoggingString(req))
		return &emptypb.Empty{}, nil
	}

	if sequenceNum := s.PaxosServer.GetStateLog().GetSequenceNumber(req); sequenceNum != 0 {
		log.Infof("[ForwardRequest] Ignored %s since already handling with sequence number %d", utils.LoggingString(req), sequenceNum)
		return &emptypb.Empty{}, nil
	}

	switch req.Transaction.Type {
	case bankpb.Type_TYPE_READ:
		s.ReadRequestHandler(req)
	case bankpb.Type_TYPE_SEND:
		if s.isIntraclusterRequest(req.Transaction) {
			s.IntraClusterRequestHandler(req)
		} else {
			s.InterClusterRequestHandler(req)
		}
	default:
		log.Fatalf("[ForwardRequest] Invalid transaction type: %s", utils.LoggingString(req))
	}

	// // Handle transaction request if not already handled
	// if sequenceNum := s.PaxosServer.GetStateLog().GetSequenceNumber(req); sequenceNum == 0 {
	// 	// TODO: Handle intercluster request
	// 	s.PaxosServer.HandleTransactionRequest(req, paxospb.PhaseType_PHASE_NULL)
	// }

	return &emptypb.Empty{}, nil
}

// ForwardReadRequest handles the forward read request and forwards it to the leader
func (s *BankServer) ForwardReadRequest(ctx context.Context, req *bankpb.TransactionRequest) (*wrapperspb.BoolValue, error) {
	if !s.config.GetAlive() {
		log.Warnf("[ForwardReadRequest] Node %s is not alive", s.ID)
		return nil, status.Errorf(codes.Unavailable, "node not alive")
	}
	if !s.PaxosServer.IsLeader() {
		log.Warnf("[ForwardReadRequest] Node %s is not leader", s.ID)
		return nil, status.Errorf(codes.Unavailable, "not leader")
	}

	return &wrapperspb.BoolValue{Value: true}, nil
}
