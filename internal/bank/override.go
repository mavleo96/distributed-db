package bank

import (
	"context"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ReconfigureNode reconfigures the node to active or inactive
func (s *BankServer) ReconfigureNode(ctx context.Context, status *wrapperspb.BoolValue) (*emptypb.Empty, error) {
	// If node status is already the same, return
	if s.config.Alive == status.Value {
		return &emptypb.Empty{}, nil
	}

	// If node is alive, set leader to empty string and start timer and catchup routine
	// TODO: Atomicity issue here
	if status.Value {
		s.PaxosServer.InitiateCatchupHandler()
		s.config.Alive = true
		s.PaxosServer.GetConfig().Alive = true
	} else {
		s.config.Alive = false
		s.PaxosServer.GetTimer().StopIfRunning()
		s.PaxosServer.GetConfig().Alive = false
	}
	log.Warnf("Node %s status changed to %v", s.ID, s.config.Alive)
	return &emptypb.Empty{}, nil
}

// ResetNode resets the server state and database
func (s *BankServer) ResetNode(ctx context.Context, req *bankpb.ResetRequest) (*emptypb.Empty, error) {
	log.Infof("Resetting node %s", s.ID)
	// Reset server state
	s.Reset(req.InitBalance)

	return &emptypb.Empty{}, nil
}

// LeaderFail overrides the leader of the cluster
func (s *BankServer) LeaderFail(ctx context.Context, in *emptypb.Empty) (*emptypb.Empty, error) {
	log.Infof("Leader failing for cluster %s", s.ID)
	s.PaxosServer.KillLeader(ctx, &emptypb.Empty{})
	s.config.Alive = s.PaxosServer.GetConfig().Alive

	log.Warnf("Node %s status changed to %v", s.ID, s.config.Alive)

	return &emptypb.Empty{}, nil
}

// Fail overrides the node to fail
func (s *BankServer) Fail(ctx context.Context, in *emptypb.Empty) (*emptypb.Empty, error) {
	log.Infof("Failing node %s", s.ID)
	s.config.Alive = false
	s.PaxosServer.GetTimer().StopIfRunning()
	s.PaxosServer.GetConfig().Alive = false

	log.Warnf("Node %s status changed to %v", s.ID, s.config.Alive)

	return &emptypb.Empty{}, nil
}

// Recover recovers the node from failure
func (s *BankServer) Recover(ctx context.Context, in *emptypb.Empty) (*emptypb.Empty, error) {
	log.Infof("Recovering node %s", s.ID)
	s.PaxosServer.InitiateCatchupHandler()
	s.config.Alive = true
	s.PaxosServer.GetConfig().Alive = true

	log.Warnf("Node %s status changed to %v", s.ID, s.config.Alive)

	return &emptypb.Empty{}, nil
}
