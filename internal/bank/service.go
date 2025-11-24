package bank

import (
	"context"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

// TransferRequest is a request to the bank server to transfer money between two accounts
func (s *BankServer) TransferRequest(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {

	// TODO: Temporary logic
	success, err := s.bankDB.UpdateDB(req.Transaction)
	if err != nil {
		return nil, err
	}
	log.Infof("TransferRequest: %s, Success: %t", req.Transaction.String(), success)

	return &bankpb.TransactionResponse{
		Timestamp: req.Timestamp,
		Sender:    req.Sender,
		NodeID:    s.Node.ID,
		Result:    utils.BoolToInt64(success),
	}, nil
}

// ReadOnlyRequest is a read-only request to the bank server
func (s *BankServer) ReadOnlyRequest(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {

	// TODO: Temporary logic
	balance, err := s.bankDB.GetBalance(req.Transaction.Sender)
	if err != nil {
		return nil, err
	}
	log.Infof("ReadOnlyRequest: %s, Balance: %d", req.Transaction.String(), balance)

	return &bankpb.TransactionResponse{
		Timestamp: req.Timestamp,
		Sender:    req.Sender,
		NodeID:    s.Node.ID,
		Result:    balance,
	}, nil
}
