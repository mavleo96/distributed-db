package bank

import (
	"context"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BenchmarkRPC is a RPC handler for the BenchmarkRPC service
func (s *BankServer) BenchmarkRPC(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {
	// Handle insert operations directly without consensus (like BenchmarkReadRPC)
	if req.Transaction.Type == bankpb.Type_TYPE_YCSB_WRITE {
		return s.handleBenchmarkInsert(ctx, req)
	}

	// Ignore if timer context is cancelled
	select {
	case <-s.PaxosServer.GetTimerCtx().Done():
		log.Warnf("[TransferRequest] Timer context cancelled; ignoring request %s", utils.LoggingString(req))
		signalCh := make(chan bool, 1)
		initiateElectionRequest := paxos.InitiateElectionRequest{
			ExpiredTime: time.Now(),
			SignalCh:    signalCh,
		}
		s.PaxosServer.GetInitiateElectionCh() <- initiateElectionRequest
		okToContinue := <-signalCh
		if !okToContinue {
			log.Warnf("[TransferRequest] Leader election failed; ignoring request %s", utils.LoggingString(req))
			return EmptyTransactionResponse, status.Errorf(codes.Aborted, "leader election failed")
		}
	default:
	}

	// Get current ballot number
	currentBallotNumber := s.PaxosServer.GetBallotNumber()
	log.Infof("[TransferRequest] Request %s to be processed with current ballot number: %s", utils.LoggingString(req), utils.LoggingString(currentBallotNumber))

	// Forward request to leader
	if currentBallotNumber.NodeID != s.ID {
		err := s.ForwardToLeaderHandler(req, currentBallotNumber)
		if err != nil {
			return EmptyTransactionResponse, status.Error(codes.Aborted, err.Error())
		}
	}

	// Leader logic

	// Ignore if proposer context not reset yet
	select {
	case <-s.PaxosServer.GetProposerCtx().Done():
		log.Warnf("[TransferRequest] Proposer context cancelled/not reset yet; ignoring request %s at %d", utils.LoggingString(req), time.Now().UnixMilli())
		return EmptyTransactionResponse, status.Errorf(codes.Aborted, "proposer context cancelled/not reset yet")
	default:
	}

	// Logger: Add received transaction request
	s.logger.AddReceivedTransactionRequest(req)

	// Duplicate requests with same timestamp are not ignored since the reply could have been lost
	benchmarkResult, executed := s.PaxosServer.GetDedupTable().GetBenchmarkResult(req.Sender, req.Timestamp)
	if executed {
		// Process the benchmark result using ProcessBenchmarkResult
		response, err := s.ProcessBenchmarkResult(req, currentBallotNumber, benchmarkResult)
		if err != nil {
			return EmptyTransactionResponse, err
		}
		// Logger: Add sent transaction response
		s.logger.AddSentTransactionResponse(response)
		return response, nil
	}

	// Handle benchmark transaction - all go through IntraClusterRequestHandler
	err := s.IntraClusterRequestHandler(req)
	if err != nil {
		return EmptyTransactionResponse, status.Error(codes.FailedPrecondition, err.Error())
	}

	// Create transaction response from dedup table
	// Get benchmark result and process it
	benchmarkResultValue, _ := s.PaxosServer.GetDedupTable().GetBenchmarkResult(req.Sender, req.Timestamp)
	response, err := s.ProcessBenchmarkResult(req, currentBallotNumber, benchmarkResultValue)
	if err != nil {
		return EmptyTransactionResponse, err
	}

	// Logger: Add sent transaction response
	s.logger.AddSentTransactionResponse(response)

	return response, nil

}

// handleBenchmarkInsert handles insert operations directly without consensus
func (s *BankServer) handleBenchmarkInsert(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {
	log.Infof("[BenchmarkRPC] Handling benchmark insert request directly: %s", utils.LoggingString(req.Transaction))

	// Get current ballot number for response
	currentBallotNumber := s.PaxosServer.GetBallotNumber()

	table := req.Transaction.Table
	key := req.Transaction.Key
	values := req.Transaction.Values

	if table == "" || key == "" {
		return EmptyTransactionResponse, status.Error(codes.InvalidArgument, "table and key are required for insert operation")
	}

	// Get encoded data from values map
	encodedData, ok := values["data"]
	if !ok || len(encodedData) == 0 {
		return EmptyTransactionResponse, status.Error(codes.InvalidArgument, "no data provided for insert")
	}

	// No locking needed for YCSB transactions - skip lock acquire/release

	// Directly insert into database
	err := s.DB.PutKeyValue(table, key, encodedData)
	if err != nil {
		log.Warnf("[BenchmarkRPC] Insert operation failed: %v", err)
		response := &bankpb.TransactionResponse{
			B:         currentBallotNumber,
			Timestamp: req.Timestamp,
			Sender:    req.Sender,
			Error:     err.Error(),
			Result:    0,
		}
		return response, nil
	}

	// Build and return response directly
	response := &bankpb.TransactionResponse{
		B:         currentBallotNumber,
		Timestamp: req.Timestamp,
		Sender:    req.Sender,
		Result:    1, // Success
	}

	return response, nil
}

// BenchmarkReadRPC is a separate RPC handler for benchmark read operations
// It directly executes the read operation like ReadRequestHandler, without going through Paxos consensus
func (s *BankServer) BenchmarkReadRPC(ctx context.Context, req *bankpb.TransactionRequest) (*bankpb.TransactionResponse, error) {
	// Ensure this is a read operation
	if req.Transaction.Type != bankpb.Type_TYPE_YCSB_READ {
		return EmptyTransactionResponse, status.Error(codes.InvalidArgument, "BenchmarkReadRPC only handles TYPE_YCSB_READ")
	}

	log.Infof("[BenchmarkReadRPC] Handling benchmark read request: %s", utils.LoggingString(req.Transaction))

	// Get current ballot number for response
	currentBallotNumber := s.PaxosServer.GetBallotNumber()

	// Directly read from database (like ReadRequestHandler)
	table := req.Transaction.Table
	key := req.Transaction.Key
	fields := req.Transaction.Fields

	if table == "" || key == "" {
		return EmptyTransactionResponse, status.Error(codes.InvalidArgument, "table and key are required for read operation")
	}

	// Get value from database
	value, err := s.DB.GetKeyValue(table, key)
	if err != nil {
		log.Warnf("[BenchmarkReadRPC] Read operation failed: %v", err)
		// Return empty result on error (key not found)
		response := &bankpb.TransactionResponse{
			B:          currentBallotNumber,
			Timestamp:  req.Timestamp,
			Sender:     req.Sender,
			ResultData: make(map[string][]byte),
		}
		return response, nil
	}

	// Build result data map
	resultData := make(map[string][]byte)
	if len(fields) > 0 {
		// If fields are specified, return value for each requested field
		for _, field := range fields {
			resultData[field] = value
		}
	} else {
		// Return all data
		resultData["data"] = value
	}

	// Build and return response directly
	response := &bankpb.TransactionResponse{
		B:          currentBallotNumber,
		Timestamp:  req.Timestamp,
		Sender:     req.Sender,
		ResultData: resultData,
	}

	return response, nil
}

// BenchmarkSendReply sends a reply to the client for a benchmark request
func (s *BankServer) ProcessBenchmarkResult(request *bankpb.TransactionRequest, currentBallotNumber *cpb.BallotNumber, benchmarkResult any) (*bankpb.TransactionResponse, error) {
	// Build response based on transaction type
	switch request.Transaction.Type {
	case bankpb.Type_TYPE_YCSB_READ:
		if resultData, ok := benchmarkResult.(map[string][]byte); ok {
			log.Infof("Benchmark RPC: Received result data for read operation: %v", resultData)
			response := &bankpb.TransactionResponse{
				B:          currentBallotNumber,
				Timestamp:  request.Timestamp,
				Sender:     request.Sender,
				ResultData: resultData,
			}
			return response, nil
		} else {
			log.Warnf("Benchmark RPC: Invalid result type for read operation: %v", benchmarkResult)
			return nil, status.Error(codes.FailedPrecondition, "invalid result type for read operation")
		}

	case bankpb.Type_TYPE_YCSB_SCAN:
		if results, ok := benchmarkResult.([]map[string][]byte); ok {
			scanResults := make([]*bankpb.ScanResult, 0, len(results))
			for _, result := range results {
				scanResults = append(scanResults, &bankpb.ScanResult{
					Fields: result,
				})
			}
			response := &bankpb.TransactionResponse{
				B:           currentBallotNumber,
				Timestamp:   request.Timestamp,
				Sender:      request.Sender,
				ScanResults: scanResults,
			}
			return response, nil
		} else {
			log.Warnf("Benchmark RPC: Invalid result type for scan operation: %v", benchmarkResult)
			return nil, status.Error(codes.FailedPrecondition, "invalid result type for scan operation")
		}

	case bankpb.Type_TYPE_YCSB_WRITE, bankpb.Type_TYPE_YSCB_UPDATE, bankpb.Type_TYPE_YCSB_DELETE:
		if result, ok := benchmarkResult.(bool); ok && result {
			response := &bankpb.TransactionResponse{
				B:         currentBallotNumber,
				Timestamp: request.Timestamp,
				Sender:    request.Sender,
				Result:    utils.BoolToInt64(result),
			}
			return response, nil
		} else {
			log.Warnf("Benchmark RPC: Invalid result type for write/update/delete operation: %v", benchmarkResult)
			return nil, status.Error(codes.FailedPrecondition, "invalid result type for write/update/delete operation")
		}

	default:
		log.Warnf("Benchmark RPC: Unknown transaction type: %s", request.Transaction.Type)
		return nil, status.Error(codes.FailedPrecondition, "unknown transaction type")
	}
}
