package statelog

import "sync"

// DedupTable represents a table of sequence number to sender, timestamp, and result with a mutex
type DedupTable struct {
	mutex              sync.RWMutex
	resultMap          map[int64][]int64 // seq -> sender, timestamp, result
	benchmarkResultMap map[int64]any     // seq -> benchmark result
}

// GetResult returns the result for a sender and timestamp
func (d *DedupTable) GetResult(sender int64, timestamp int64) (int64, bool) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()
	for _, record := range d.resultMap {
		if record[0] == sender && record[1] == timestamp {
			return record[2], true
		}
	}
	return -1000, false // This value is to detect bugs in the code
}

// AddResult adds a result for a sender and timestamp
func (d *DedupTable) AddResult(seq int64, sender int64, timestamp int64, result int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.resultMap[seq] = []int64{sender, timestamp, result}
}

// AddBenchmarkResult adds a benchmark result for a sequence number
func (d *DedupTable) AddBenchmarkResult(seq int64, sender int64, timestamp int64, benchmarkResult any) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.benchmarkResultMap[seq] = []any{sender, timestamp, benchmarkResult}
}

// GetBenchmarkResult returns the benchmark result for a sequence number
func (d *DedupTable) GetBenchmarkResult(sender int64, timestamp int64) (any, bool) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()
	for _, record := range d.benchmarkResultMap {
		record := record.([]any)
		if record[0] == sender && record[1] == timestamp {
			return record[2], true
		}
	}
	return nil, false
}

// Reset resets the dedup table
func (d *DedupTable) Reset() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.resultMap = make(map[int64][]int64)
	d.benchmarkResultMap = make(map[int64]any)
}

// CreateDedupTable creates a new dedup table
func CreateDedupTable() *DedupTable {
	return &DedupTable{
		mutex:              sync.RWMutex{},
		resultMap:          make(map[int64][]int64),
		benchmarkResultMap: make(map[int64]any),
	}
}
