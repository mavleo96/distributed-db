package distributeddb

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

const (
	maxAttempts   = 5
	clientTimeout = 1000 * time.Millisecond
)

// ProcessBenchmarkTransaction processes a benchmark transaction with retries and updates the leader node if leader changes
func ProcessBenchmarkTransaction(ctx context.Context, workerID int64, t *bankpb.Transaction, nodeMap models.NodeMap, leaderNode string, timestamp int64) (*bankpb.TransactionResponse, error) {
	// Create a TransactionRequest with timestamp (uid) and sender
	request := &bankpb.TransactionRequest{
		Transaction: t,
		Timestamp:   timestamp,
		Sender:      t.Sender,
	}

	// Determine which RPC to use based on transaction type
	useReadRPC := t.Type == bankpb.Type_TYPE_YCSB_READ

	// Retry loop
retryLoop:
	for attempt := 1; attempt <= maxAttempts; attempt++ {

		// Send request to leader node if 1st attempt, otherwise send request to all nodes
		// and collect responses in a channel
		responseCh := make(chan *bankpb.TransactionResponse)
		wg := sync.WaitGroup{}
		if attempt == 1 {
			wg.Add(1)
			go func(node *models.Node) {
				defer wg.Done()
				var response *bankpb.TransactionResponse
				var err error
				if useReadRPC {
					response, err = node.BankClient.BenchmarkReadRPC(ctx, request)
				} else {
					response, err = node.BankClient.BenchmarkRPC(ctx, request)
				}
				if err != nil {
					// log.Errorf("Error sending request to leader node: %v", err)
					return
				}
				responseCh <- response
			}(nodeMap[leaderNode])
		} else {
			for _, node := range nodeMap {
				wg.Add(1)
				go func(node *models.Node) {
					defer wg.Done()
					var response *bankpb.TransactionResponse
					var err error
					if useReadRPC {
						response, err = node.BankClient.BenchmarkReadRPC(ctx, request)
					} else {
						response, err = node.BankClient.BenchmarkRPC(ctx, request)
					}
					if err != nil {
						// log.Errorf("Error sending request to node: %v", err)
						return
					}
					responseCh <- response
				}(node)
			}
		}

		// Wait for response or timeout or context done
		select {
		case <-ctx.Done():
			go func() {
				wg.Wait()
				close(responseCh)
			}()
			log.Warnf("Worker %d: %s <- context done", workerID, utils.LoggingString(request))
			return nil, errors.New("context done")
		case <-time.After(clientTimeout):
			go func() {
				wg.Wait()
				close(responseCh)
			}()
			log.Warnf("Worker %d: %s <- timeout attempt %d", workerID, utils.LoggingString(request), attempt)
			continue retryLoop
		case response := <-responseCh:
			go func() {
				wg.Wait()
				close(responseCh)
			}()
			// log.Infof("Worker %d: %s <- %s", workerID, utils.LoggingString(request), utils.LoggingString(response))
			return response, nil
		}
	}

	return nil, errors.New("transaction failed after max attempts")
}

// ProcessBenchmarkTransactionToAll sends a benchmark transaction to all nodes in the cluster
func ProcessBenchmarkTransactionToAll(ctx context.Context, workerID int64, t *bankpb.Transaction, nodeMap models.NodeMap, timestamp int64) (*bankpb.TransactionResponse, error) {
	// Create a TransactionRequest with timestamp (uid) and sender
	request := &bankpb.TransactionRequest{
		Transaction: t,
		Timestamp:   timestamp,
		Sender:      t.Sender,
	}

	// Determine which RPC to use based on transaction type
	useReadRPC := t.Type == bankpb.Type_TYPE_YCSB_READ

	// Send request to all nodes and collect responses in a channel
	responseCh := make(chan *bankpb.TransactionResponse, len(nodeMap))
	wg := sync.WaitGroup{}

	for _, node := range nodeMap {
		wg.Add(1)
		go func(node *models.Node) {
			defer wg.Done()
			var response *bankpb.TransactionResponse
			var err error
			if useReadRPC {
				response, err = node.BankClient.BenchmarkReadRPC(ctx, request)
			} else {
				response, err = node.BankClient.BenchmarkRPC(ctx, request)
			}
			if err != nil {
				// log.Errorf("Error sending request to node: %v", err)
				return
			}
			responseCh <- response
		}(node)
	}

	// Wait for at least one response or timeout or context done
	select {
	case <-ctx.Done():
		go func() {
			wg.Wait()
			close(responseCh)
		}()
		log.Warnf("Worker %d: %s <- context done", workerID, utils.LoggingString(request))
		return nil, errors.New("context done")
	case <-time.After(clientTimeout):
		go func() {
			wg.Wait()
			close(responseCh)
		}()
		log.Warnf("Worker %d: %s <- timeout", workerID, utils.LoggingString(request))
		return nil, errors.New("timeout waiting for response")
	case response := <-responseCh:
		go func() {
			wg.Wait()
			close(responseCh)
		}()
		// log.Infof("Worker %d: %s <- %s", workerID, utils.LoggingString(request), utils.LoggingString(response))
		return response, nil
	}
}
