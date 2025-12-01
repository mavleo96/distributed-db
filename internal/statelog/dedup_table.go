package statelog

import "sync"

// DedupTable represents a table of sender to timestamp and result with a mutex
type DedupTable struct {
	mutex        sync.RWMutex
	timestampMap map[int64]int64
	resultMap    map[int64]int64
}

// GetLastResult returns the last result for a sender
func (d *DedupTable) GetLastResult(sender int64) (int64, int64) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()
	return d.timestampMap[sender], d.resultMap[sender]
}

// UpdateLastResult updates the last result for a sender
func (d *DedupTable) UpdateLastResult(sender int64, timestamp int64, result int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.timestampMap[sender] = timestamp
	d.resultMap[sender] = result
}

// Reset resets the dedup table
func (d *DedupTable) Reset() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.timestampMap = make(map[int64]int64, 10)
	d.resultMap = make(map[int64]int64, 10)
}

// CreateDedupTable creates a new dedup table
func CreateDedupTable() *DedupTable {
	return &DedupTable{
		mutex:        sync.RWMutex{},
		timestampMap: make(map[int64]int64, 10),
		resultMap:    make(map[int64]int64, 10),
	}
}
