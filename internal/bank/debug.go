package bank

import (
	"context"
	"fmt"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// PrintLog prints the log of the server
func (s *BankServer) PrintLog(ctx context.Context, req *bankpb.PrintRequestMessage) (*emptypb.Empty, error) {
	log.Infof("Print log command received")

	fmt.Printf("LOG IN TEST SET %d:\n", req.TestSet)
	return s.PaxosServer.PrintLog(ctx, &emptypb.Empty{})
}

// PrintBalance prints the balance of the server
func (s *BankServer) PrintBalance(ctx context.Context, req *bankpb.PrintRequestMessage) (*wrapperspb.Int64Value, error) {
	log.Infof("Print balance command received")

	fmt.Printf("BALANCE FOR %d IN TEST SET %d:\n", req.Parameter, req.TestSet)
	output, err := s.PaxosServer.PrintBalance(ctx, &wrapperspb.Int64Value{Value: req.Parameter})
	if err == nil {
		fmt.Printf("BALANCE: %d\n", output.Value)
	} else {
		fmt.Printf("ERROR: %v\n", err)
	}
	return output, nil
}

// PrintDB prints the database of the server
func (s *BankServer) PrintDB(ctx context.Context, req *bankpb.PrintRequestMessage) (*bankpb.AccountBalances, error) {
	log.Infof("Print database command received")

	fmt.Printf("DATABASE IN TEST SET %d:\n", req.TestSet)
	return s.PaxosServer.PrintDB(ctx, &emptypb.Empty{})
}

// PrintStatus prints the status of the server
func (s *BankServer) PrintStatus(ctx context.Context, req *bankpb.PrintRequestMessage) (*emptypb.Empty, error) {
	log.Infof("Print status command received")

	fmt.Printf("STATUS IN TEST SET %d:\n", req.TestSet)
	return s.PaxosServer.PrintStatus(ctx, &wrapperspb.Int64Value{Value: req.Parameter})
}

// PrintView prints the view of the server
func (s *BankServer) PrintView(ctx context.Context, req *bankpb.PrintRequestMessage) (*emptypb.Empty, error) {
	log.Infof("Print view command received")

	fmt.Printf("NEW VIEW MESSAGES IN TEST SET %d:\n", req.TestSet)
	return s.PaxosServer.PrintView(ctx, &emptypb.Empty{})
}
