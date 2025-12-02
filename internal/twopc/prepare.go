package twopc

import (
	"context"

	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
)

func (s *TwoPCServer) SendPrepareRequest(ctx context.Context, req *twopcpb.TwoPCPrepareMessage) (*twopcpb.TwoPCPrepareResponse, error) {
	return nil, nil
}

func (s *TwoPCServer) PreparePhaseRequest(ctx context.Context, req *twopcpb.TwoPCPrepareMessage) (*twopcpb.TwoPCPrepareResponse, error) {
	return nil, nil
}
