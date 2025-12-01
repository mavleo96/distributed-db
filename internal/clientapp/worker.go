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
	mutex       sync.Mutex
	workers     int64
	workerChMap map[int64]chan any
	signalCh    chan int64
	activeCount int64
	process     func(workerID int64, data any) (any, error)
	wg          sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
}

// GetWorkerCh returns the worker channel to send data to a given worker ID
func (wp *WorkerPool) GetWorkerCh(workerID int64) chan<- any {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	return wp.workerChMap[workerID]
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
	return wp.activeCount
}

// IncrementActiveCount increments the active count
func (wp *WorkerPool) IncrementActiveCount() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	wp.activeCount++
}

// DecrementActiveCount decrements the active count
func (wp *WorkerPool) DecrementActiveCount() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()
	wp.activeCount--
}

// Work is a worker function that receives data from a worker channel and sends a signal to a signal channel
func (wp *WorkerPool) Work(workerID int64) {
	// Signal ready
	wp.signalCh <- workerID

	for {
		select {
		case <-wp.ctx.Done():
			log.Infof("Worker %d: Context done. Exiting...", workerID)
			return
		case data := <-wp.workerChMap[workerID]:
			wp.IncrementActiveCount()
			response, err := wp.process(workerID, data)
			if err != nil {
				log.Errorf("Worker %d: Error: %s", workerID, err)
			}
			log.Infof("Worker %d: %s <- %s", workerID, utils.LoggingString(data.(*bankpb.Transaction)), utils.LoggingString(response.(*bankpb.TransactionResponse)))
			wp.DecrementActiveCount()
			wp.signalCh <- workerID
		}
	}
}

// Start starts the worker pool
func (wp *WorkerPool) Start() {
	wp.mutex.Lock()
	defer wp.mutex.Unlock()

	// Start workers
	for i := range wp.workers {
		log.Infof("WorkerPool: Starting worker %d...", i)
		wp.wg.Go(func() { wp.Work(int64(i)) })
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

	// Create a new worker pool
	return &WorkerPool{
		mutex:       sync.Mutex{},
		workers:     workers,
		workerChMap: workerChMap,
		signalCh:    signalCh,
		activeCount: 0,
		process:     process,
		wg:          sync.WaitGroup{},
		ctx:         ctx,
		cancel:      cancel,
	}
}
