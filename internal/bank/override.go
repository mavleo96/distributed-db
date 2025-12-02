package bank

import (
	"context"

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
