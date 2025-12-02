package clientapp

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
)

// PerformanceMetrics is a struct that contains the performance metrics of the system.
type PerformanceMetrics struct {
	mutex        sync.Mutex
	started      bool
	stopped      bool
	startTime    time.Time
	endTime      time.Time
	stopDuration time.Duration
	latencyNums  []time.Duration
}

// Start starts the performance metrics.
func (p *PerformanceMetrics) Start() bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.started && p.stopped {
		p.stopDuration += time.Since(p.endTime)
		p.endTime = time.Time{}
		p.stopped = false
		return true
	}
	if p.started && !p.stopped {
		return false
	}
	p.started = true
	p.stopped = false
	p.startTime = time.Now()
	p.stopDuration = 0
	return true
}

// Stop stops the performance metrics.
func (p *PerformanceMetrics) Stop() bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.started {
		return false
	}
	if p.stopped {
		return false
	}
	p.stopped = true
	p.endTime = time.Now()
	return true
}

// AddLatency adds a latency to the performance metrics.
func (p *PerformanceMetrics) AddLatency(latency time.Duration) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.started {
		return false
	}
	if p.stopped {
		return false
	}
	p.latencyNums = append(p.latencyNums, latency)
	return true
}

// Throughput returns the throughput of the system.
func (p *PerformanceMetrics) Throughput() (float64, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.started {
		return 0, errors.New("performance metrics not started")
	}
	if !p.stopped {
		return 0, errors.New("performance metrics not stopped")
	}
	if len(p.latencyNums) == 0 {
		return 0, errors.New("no latency data")
	}
	return float64(len(p.latencyNums)) / (p.endTime.Sub(p.startTime).Seconds() - p.stopDuration.Seconds()), nil
}

// Latency returns the latency of the system.
func (p *PerformanceMetrics) Latency() (time.Duration, time.Duration, time.Duration, time.Duration, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.started {
		return 0, 0, 0, 0, errors.New("performance metrics not started")
	}
	if !p.stopped {
		return 0, 0, 0, 0, errors.New("performance metrics not stopped")
	}
	if len(p.latencyNums) == 0 {
		return 0, 0, 0, 0, errors.New("no latency data")
	}
	min := utils.Min(p.latencyNums)
	max := utils.Max(p.latencyNums)
	slices.Sort(p.latencyNums)
	median := p.latencyNums[len(p.latencyNums)/2]
	if len(p.latencyNums)%2 == 0 {
		median = (p.latencyNums[len(p.latencyNums)/2-1] + p.latencyNums[len(p.latencyNums)/2]) / 2
	}
	var sum time.Duration
	for _, v := range p.latencyNums {
		sum += v
	}
	var avg time.Duration
	if len(p.latencyNums) > 0 {
		avg = sum / time.Duration(len(p.latencyNums))
	}
	return avg, median, min, max, nil
}

// Reset resets the performance metrics.
func (p *PerformanceMetrics) Reset() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.started = false
	p.stopped = false
	p.startTime = time.Time{}
	p.endTime = time.Time{}
	p.stopDuration = 0
	p.latencyNums = make([]time.Duration, 0)
}

// PrintPerformanceMetrics prints the performance metrics.
func PrintPerformanceMetrics(p *PerformanceMetrics) {
	throughput, err := p.Throughput()
	if err != nil {
		fmt.Println("Error getting throughput:", err)
		return
	}
	avgLatency, medianLatency, minLatency, maxLatency, err := p.Latency()
	if err != nil {
		fmt.Println("Error getting latency:", err)
		return
	}
	fmt.Printf(
		"Throughput: %.2f ops/s; Latency: avg: %d ms, median: %d ms, min: %d ms, max: %d ms\n",
		throughput,
		avgLatency.Milliseconds(),
		medianLatency.Milliseconds(),
		minLatency.Milliseconds(),
		maxLatency.Milliseconds(),
	)
}

// CreatePerformanceMetrics creates a new performance metrics.
func CreatePerformanceMetrics() *PerformanceMetrics {
	return &PerformanceMetrics{
		mutex:        sync.Mutex{},
		started:      false,
		stopped:      false,
		startTime:    time.Time{},
		endTime:      time.Time{},
		stopDuration: 0,
		latencyNums:  make([]time.Duration, 0),
	}
}
