package clientapp

import (
	"context"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

// WorkerPool is a simple goroutine worker pool to process data
// Implementation Details:
// Worker pool is created with input number of workers, main context, and process function.
// Workers are started in a goroutine and receive data from a channel. Workers send a signal to a channel when they complete a work.
// WorkerPool lifecycle is managed by the derived context and wait group. Active count is used to track the number of active workers.

// WorkerPool is a pool of workers that can be used to process data
type WorkerPool struct {
	mutex         sync.Mutex
	workers       int64
	workerChMap   map[int64]chan any
	signalCh      chan int64
	activeWorkers map[int64]bool
	process       func(workerID int64, data any) (any, error)
	wg            sync.WaitGroup
	ctx           context.Context
	cancel        context.CancelFunc
}

// GetSignalCh returns the signal channel to receive signals from workers
func (wp *WorkerPool) GetSignalCh() <-chan int64 {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	return wp.signalCh
}

// GetActiveCount returns the active count
func (wp *WorkerPool) GetActiveCount() int64 {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	activeCount := int64(0)
	for _, active := range wp.activeWorkers {
		if active {
			activeCount++
		}
	}
	return activeCount
}

// AssignWork atomically finds an idle worker, marks it as active, and returns the worker channel.
// Returns (workerID, channel, true) if successful, or (-1, nil, false) if no idle workers are available.
// The worker won't be marked as idle until it receives work, completes it and sends signal to the coordinator.
func (wp *WorkerPool) AssignWork() (int64, chan<- any, bool) {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()

	// Find an idle worker
	for workerID, active := range wp.activeWorkers {
		if !active {
			// Atomically mark as active and return the channel
			wp.activeWorkers[workerID] = true
			return workerID, wp.workerChMap[workerID], true
		}
	}
	return -1, nil, false
}

// Start starts the worker pool
func (wp *WorkerPool) Start() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()

	// Start workers
	for i := range wp.workers {
		log.Infof("WorkerPool: Starting worker %d...", i)
		wp.wg.Go(func() { wp.work(int64(i)) })
	}
}

// Stop stops the worker pool
func (wp *WorkerPool) Stop() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	// Stop workers
	wp.cancel()
	wp.wg.Wait()

	// Reset context and cancel function
	wp.ctx, wp.cancel = context.WithCancel(context.Background())
	log.Infof("WorkerPool: Worker pool stopped and context reset")
}

// Close closes the worker pool
func (wp *WorkerPool) Close() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	// Cancel context and wait for workers to complete
	wp.cancel()
	wp.wg.Wait()

	// Close channels
	for _, workerCh := range wp.workerChMap {
		close(workerCh)
	}
	close(wp.signalCh)
	log.Infof("WorkerPool: Worker pool closed")
}

// Internal functions

// markAsIdle marks the worker as idle
func (wp *WorkerPool) markAsIdle(workerID int64) {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	wp.activeWorkers[workerID] = false
}

// work is a worker function that receives data from a worker channel and sends a signal to a signal channel
func (wp *WorkerPool) work(workerID int64) {
	for {
		select {
		case <-wp.ctx.Done():
			log.Infof("Worker %d: Context done. Exiting...", workerID)
			return
		case data := <-wp.workerChMap[workerID]:
			response, err := wp.process(workerID, data)
			if err != nil {
				log.Errorf("Worker %d: Error: %s", workerID, err)
			}
			log.Infof("Worker %d: %s <- %s", workerID, utils.LoggingString(data.(*bankpb.Transaction)), utils.LoggingString(response.(*bankpb.TransactionResponse)))
			wp.signalCh <- workerID
			// Mark as idle AFTER sending signal to avoid blocking condition
			// This ensures the worker is marked idle after sending signal to avoid blocking the coordinator
			wp.markAsIdle(workerID)
		}
	}
}

// Builder functions

// NewWorkerPool creates a new worker pool
func NewWorkerPool(workers int64, process func(workerID int64, data any) (any, error)) *WorkerPool {
	// Create a context for the worker pool
	ctx, cancel := context.WithCancel(context.Background())

	// Create a channel to send data to each worker
	workerChMap := make(map[int64]chan any)
	for i := range workers {
		workerChMap[i] = make(chan any)
	}

	// Create a common signal channel for all workers; workers will send their worker ID when they complete a work
	signalCh := make(chan int64)

	// Create a map to track idle workers
	activeWorkers := make(map[int64]bool)
	for i := range workers {
		activeWorkers[i] = false
	}

	// Create a new worker pool
	return &WorkerPool{
		mutex:         sync.Mutex{},
		workers:       workers,
		workerChMap:   workerChMap,
		signalCh:      signalCh,
		activeWorkers: activeWorkers,
		process:       process,
		wg:            sync.WaitGroup{},
		ctx:           ctx,
		cancel:        cancel,
	}
}
