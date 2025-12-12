package clientapp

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
	maxAttempts   = 1000
	clientTimeout = 1000 * time.Millisecond
)

// ProcessTransaction processes a transaction with retries and updates the leader node if leader changes
func ProcessTransaction(ctx context.Context, workerID int64, t *bankpb.Transaction, nodeMap map[string]*models.Node, leaderNode string, timestamp int64) (*bankpb.TransactionResponse, error) {
	// Create a TransactionRequest with timestamp (uid) and sender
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
				response, err = node.BankClient.TransferRequest(ctx, request)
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
					response, err = node.BankClient.TransferRequest(ctx, request)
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
			log.Infof("Worker %d: %s <- %s", workerID, utils.LoggingString(request), utils.LoggingString(response))
			return response, nil
		}
	}

	return nil, errors.New("transaction failed after max attempts")
}
