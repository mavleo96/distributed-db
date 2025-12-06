package bank

import (
	"context"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// InitAccountsRequest handles the init accounts request
func (s *BankServer) InitAccountsRequest(ctx context.Context, req *bankpb.AccountMapping) (*wrapperspb.BoolValue, error) {
	log.Infof("Init accounts request received")
	s.mu.Lock()
	defer s.mu.Unlock()

	// Update shard map
	s.shardMap = req.Mapping

	// Initialize accounts
	err := s.DB.CreateAccounts(req.Balances)
	if err != nil {
		log.Errorf("Error initializing accounts: %v", err)
		return &wrapperspb.BoolValue{Value: false}, status.Errorf(codes.Internal, "error initializing accounts in database: %v", err)
	}
	log.Infof("Accounts initialized successfully")
	return &wrapperspb.BoolValue{Value: true}, nil
}

// ReshardRequestGet handles the reshard request get
func (s *BankServer) ReshardRequestGet(ctx context.Context, req *emptypb.Empty) (*bankpb.AccountBalances, error) {
	log.Infof("Reshard request received")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reshardInProgress {
		return nil, status.Errorf(codes.AlreadyExists, "reshard in progress")
	}
	s.reshardInProgress = true

	// Get account balances
	balances, err := s.DB.RemoveAllAccounts()
	if err != nil {
		log.Errorf("Error removing all accounts: %v", err)
		return nil, status.Errorf(codes.Internal, "error removing all accounts: %v", err)
	}

	s.config.SetAlive(false)

	return &bankpb.AccountBalances{Balances: balances}, nil
}

// ReshardRequestPut handles the reshard request put
func (s *BankServer) ReshardRequestPut(ctx context.Context, req *bankpb.AccountMapping) (*wrapperspb.BoolValue, error) {
	log.Infof("Reshard request put received")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.reshardInProgress {
		return nil, status.Errorf(codes.NotFound, "reshard not in progress")
	}
	s.reshardInProgress = false

	// Put account balances
	err := s.DB.CreateAccounts(req.Balances)
	if err != nil {
		log.Errorf("Error putting account balances: %v", err)
		return &wrapperspb.BoolValue{Value: false}, status.Errorf(codes.Internal, "error putting account balances: %v", err)
	}

	// Update shard map
	s.shardMap = req.Mapping

	s.config.SetAlive(true)

	return &wrapperspb.BoolValue{Value: true}, nil
}
