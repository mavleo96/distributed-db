package clientapp

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	log "github.com/sirupsen/logrus"
)

// PerformanceMetrics is a struct that contains the performance metrics of the system.
type PerformanceMetrics struct {
	mutex         sync.Mutex
	started       bool
	stopped       bool
	startTime     time.Time
	endTime       time.Time
	pauseDuration time.Duration
	latencyNums   []time.Duration
}

// LatencyStats is a struct that contains the latency statistics of the system.
type LatencyStats struct {
	avgLatency   time.Duration
	minLatency   time.Duration
	maxLatency   time.Duration
	percentile50 time.Duration
	percentile90 time.Duration
	percentile95 time.Duration
	percentile99 time.Duration
}

// Start starts the performance metrics.
func (p *PerformanceMetrics) Start() bool {
	log.Infof("PerformanceMetrics: Starting performance metrics")
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.started && p.stopped {
		p.pauseDuration += time.Since(p.endTime)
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
	p.pauseDuration = 0
	p.endTime = time.Time{}
	return true
}

// Stop stops the performance metrics.
func (p *PerformanceMetrics) Stop() bool {
	log.Infof("PerformanceMetrics: Stopping performance metrics")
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
	return float64(len(p.latencyNums)) / (p.endTime.Sub(p.startTime) - p.pauseDuration).Seconds(), nil
}

// Latency returns the latency of the system.
func (p *PerformanceMetrics) Latency() (LatencyStats, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if !p.started {
		return LatencyStats{}, errors.New("performance metrics not started")
	}
	if !p.stopped {
		return LatencyStats{}, errors.New("performance metrics not stopped")
	}
	if len(p.latencyNums) == 0 {
		return LatencyStats{}, errors.New("no latency data")
	}
	min := utils.Min(p.latencyNums)
	max := utils.Max(p.latencyNums)
	slices.Sort(p.latencyNums)
	percentile50 := p.latencyNums[len(p.latencyNums)*50/100]
	percentile90 := p.latencyNums[len(p.latencyNums)*90/100]
	percentile95 := p.latencyNums[len(p.latencyNums)*95/100]
	percentile99 := p.latencyNums[len(p.latencyNums)*99/100]
	var sum time.Duration
	for _, v := range p.latencyNums {
		sum += v
	}
	var avg time.Duration
	if len(p.latencyNums) > 0 {
		avg = sum / time.Duration(len(p.latencyNums))
	}
	return LatencyStats{
		avgLatency:   avg,
		minLatency:   min,
		maxLatency:   max,
		percentile50: percentile50,
		percentile90: percentile90,
		percentile95: percentile95,
		percentile99: percentile99,
	}, nil
}

// Reset resets the performance metrics.
func (p *PerformanceMetrics) Reset() {
	log.Infof("PerformanceMetrics: Resetting performance metrics")
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.started = false
	p.stopped = false
	p.startTime = time.Time{}
	p.endTime = time.Time{}
	p.pauseDuration = 0
	p.latencyNums = make([]time.Duration, 0)
}

// PrintPerformanceMetrics prints the performance metrics.
func PrintPerformanceMetrics(p *PerformanceMetrics) {
	throughput, err := p.Throughput()
	if err != nil {
		fmt.Println("Error getting throughput:", err)
		return
	}
	latencyStats, err := p.Latency()
	if err != nil {
		fmt.Println("Error getting latency:", err)
		return
	}
	fmt.Printf(
		"Throughput: %.2f ops/s; Latency: avg: %d ms, min: %d ms, max: %d ms, 50th: %d ms, 90th: %d ms, 95th: %d ms, 99th: %d ms\n",
		throughput,
		latencyStats.avgLatency.Milliseconds(),
		latencyStats.minLatency.Milliseconds(),
		latencyStats.maxLatency.Milliseconds(),
		latencyStats.percentile50.Milliseconds(),
		latencyStats.percentile90.Milliseconds(),
		latencyStats.percentile95.Milliseconds(),
		latencyStats.percentile99.Milliseconds(),
	)
}

// CreatePerformanceMetrics creates a new performance metrics.
func CreatePerformanceMetrics() *PerformanceMetrics {
	return &PerformanceMetrics{
		mutex:         sync.Mutex{},
		started:       false,
		stopped:       false,
		startTime:     time.Time{},
		endTime:       time.Time{},
		pauseDuration: 0,
		latencyNums:   make([]time.Duration, 0),
	}
}
