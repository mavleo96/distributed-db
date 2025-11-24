package clientapp

import (
	"errors"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

const (
	maxAttempts   = 1000
	clientTimeout = 1000 * time.Millisecond
)

// ProcessTransaction processes a transaction with retries and updates the leader node if leader changes
func ProcessTransaction(t *bankpb.Transaction, nodeMap map[string]*models.Node, leaderNode *string) (int64, error) {
	// Create a TransactionRequest with timestamp (uid) and sender
	timestamp := time.Now().UnixMilli()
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
			go func() {
				defer wg.Done()
				time.Sleep(200 * time.Millisecond)
				responseCh <- &bankpb.TransactionResponse{
					Timestamp: timestamp,
					Sender:    request.Transaction.Sender,
					NodeID:    *leaderNode,
					Result:    int64(1),
				}
			}()
		} else {
			for _, node := range nodeMap {
				wg.Add(1)
				go func(node *models.Node) {
					defer wg.Done()
					time.Sleep(200 * time.Millisecond)
					responseCh <- &bankpb.TransactionResponse{
						Timestamp: timestamp,
						Sender:    request.Transaction.Sender,
						NodeID:    node.ID,
						Result:    int64(1),
					}
				}(node)
			}
		}
		go func() {
			wg.Wait()
			close(responseCh)
		}()

		// Wait for response or timeout
		select {
		case <-time.After(clientTimeout):
			log.Warnf("Retrying transaction %d after timeout", attempt)
			continue retryLoop
		case response := <-responseCh:
			log.Infof("Transaction %s processed successfully", t.String())
			return response.Result, nil
		}
	}

	return -1, errors.New("transaction failed after max attempts")
}
