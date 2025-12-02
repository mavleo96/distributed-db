package clientapp

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
)

const (
	maxAttempts   = 1000
	clientTimeout = 1000 * time.Millisecond
)

// ProcessTransaction processes a transaction with retries and updates the leader node if leader changes
func ProcessTransaction(t *bankpb.Transaction, nodeMap map[string]*models.Node, leaderNode string, timestamp int64) (*bankpb.TransactionResponse, error) {
	// Create a TransactionRequest with timestamp (uid) and sender
	// timestamp := time.Now().UnixMilli()
	request := &bankpb.TransactionRequest{
		Transaction: t,
		Timestamp:   timestamp,
		Sender:      t.Sender,
	}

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
				if request.Transaction.Type == bankpb.Type_TYPE_SEND {
					response, err = node.BankClient.TransferRequest(context.Background(), request)
				} else {
					// response, err = node.PaxosClient.ReadOnlyRequest(context.Background(), request)
					response, err = &bankpb.TransactionResponse{
						B:         &cpb.BallotNumber{N: 0, NodeID: "n0"},
						Timestamp: request.Timestamp,
						Sender:    request.Sender,
						Result:    10000,
					}, nil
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
					if request.Transaction.Type == bankpb.Type_TYPE_SEND {
						response, err = node.BankClient.TransferRequest(context.Background(), request)
					} else {
						// response, err = node.PaxosClient.ReadOnlyRequest(context.Background(), request)
						response, err = &bankpb.TransactionResponse{
							B:         &cpb.BallotNumber{N: 0, NodeID: "n0"},
							Timestamp: request.Timestamp,
							Sender:    request.Sender,
							Result:    10000,
						}, nil
					}
					if err != nil {
						// log.Errorf("Error sending request to node: %v", err)
						return
					}
					responseCh <- response
				}(node)
			}
		}

		// Wait for response or timeout
		select {
		case <-time.After(clientTimeout):
			go func() {
				wg.Wait()
				close(responseCh)
			}()
			continue retryLoop
		case response := <-responseCh:
			go func() {
				wg.Wait()
				close(responseCh)
			}()
			return response, nil
		}
	}

	return nil, errors.New("transaction failed after max attempts")
}
