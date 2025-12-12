package distributeddb

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

// Read reads a record from DistributedDB
func (p *DistributedDB) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	clientID := ctx.Value(clientIDKey).(string)

	// Use Sender as the key (int64)
	senderKeyInt64 := int64(clientID[0])
	senderKeyStr := fmt.Sprintf("%d", senderKeyInt64)

	timestamp := time.Now().UnixNano()
	tx := &bankpb.Transaction{
		Type:   bankpb.Type_TYPE_YCSB_READ,
		Sender: senderKeyInt64,
		Table:  table,
		Key:    senderKeyStr, // Use Sender as key
		Fields: fields,
	}

	// Get cluster from shard map (using Sender as key)
	p.shardMutex.RLock()
	clusterID, found := p.shardMap[senderKeyStr]
	p.shardMutex.RUnlock()

	if !found {
		// Key not in shard map, determine cluster (hash-based using Sender)
		clusterID = p.getClusterForKey(senderKeyStr)
	}

	clusterNodes := p.clusterMap[clusterID]
	if len(clusterNodes) == 0 {
		return nil, fmt.Errorf("no cluster found for key %d", senderKeyInt64)
	}

	// Get leader for this cluster (thread-safe)
	leaderNode := p.getLeader(clusterID, clusterNodes)

	// Send request to the cluster using ProcessBenchmarkTransaction (which has retry logic)
	response, err := ProcessBenchmarkTransaction(ctx, 0, tx, clusterNodes, leaderNode, timestamp)
	if err != nil {
		return nil, fmt.Errorf("%s: Read error from cluster %s: %v", clientID, clusterID, err)
	}

	// Update leader if changed
	if response != nil && response.B != nil && response.B.NodeID != "" {
		p.updateLeaderIfChanged(clusterID, response.B.NodeID)
	}

	// Check if successful
	if response == nil {
		return nil, fmt.Errorf("%d; no response received from cluster", timestamp)
	}
	if response.Error != "" {
		return nil, fmt.Errorf("%d; Read error: %s", timestamp, response.Error)
	}

	return response.ResultData, nil
}

// Scan scans records from DistributedDB
func (p *DistributedDB) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	clientID := ctx.Value(clientIDKey).(string)

	// Use Sender as the key (int64)
	senderKeyInt64 := int64(clientID[0])
	senderKeyStr := fmt.Sprintf("%d", senderKeyInt64)

	timestamp := time.Now().UnixNano()
	tx := &bankpb.Transaction{
		Type:      bankpb.Type_TYPE_YCSB_SCAN,
		Sender:    senderKeyInt64,
		Table:     table,
		StartKey:  senderKeyStr, // Use Sender as key
		ScanCount: int64(count),
		Fields:    fields,
	}

	// Get cluster from shard map (using Sender as key)
	p.shardMutex.RLock()
	clusterID, found := p.shardMap[senderKeyStr]
	p.shardMutex.RUnlock()

	if !found {
		// Key not in shard map, determine cluster (hash-based using Sender)
		clusterID = p.getClusterForKey(senderKeyStr)
	}

	clusterNodes := p.clusterMap[clusterID]
	if len(clusterNodes) == 0 {
		return nil, fmt.Errorf("no cluster found for key %d", senderKeyInt64)
	}

	// Get leader for this cluster (thread-safe)
	leaderNode := p.getLeader(clusterID, clusterNodes)

	// Send request to the cluster using ProcessBenchmarkTransaction (which has retry logic)
	response, err := ProcessBenchmarkTransaction(ctx, 0, tx, clusterNodes, leaderNode, timestamp)
	if err != nil {
		return nil, fmt.Errorf("%s: Scan error from cluster %s: %v", clientID, clusterID, err)
	}

	// Update leader if changed
	if response != nil && response.B != nil && response.B.NodeID != "" {
		p.updateLeaderIfChanged(clusterID, response.B.NodeID)
	}

	// Check if successful
	if response == nil {
		return nil, fmt.Errorf("%d; no response received from cluster", timestamp)
	}
	if response.Error != "" {
		return nil, fmt.Errorf("%d; Scan error: %s", timestamp, response.Error)
	}

	// Convert []*bankpb.ScanResult to []map[string][]byte
	scanResults := make([]map[string][]byte, 0, len(response.ScanResults))
	for _, sr := range response.ScanResults {
		if sr != nil {
			scanResults = append(scanResults, sr.Fields)
		}
	}

	return scanResults, nil
}

// Insert inserts a record through DistributedDB
// Uses Sender (int64) as the key and extracts int64 value from values map
func (p *DistributedDB) Insert(ctx context.Context, table string, key string, values map[string][]byte) error {
	clientID := ctx.Value(clientIDKey).(string)

	// Use Sender as the key (int64)
	senderKeyInt64 := int64(clientID[0])
	senderKeyStr := fmt.Sprintf("%d", senderKeyInt64)

	// Extract int64 value from values map
	// Assume the value is stored as bytes that represent an int64
	var valueInt64 int64
	if valueBytes, ok := values["value"]; ok && len(valueBytes) >= 8 {
		valueInt64 = int64(binary.LittleEndian.Uint64(valueBytes[:8]))
	} else if valueBytes, ok := values["data"]; ok && len(valueBytes) >= 8 {
		valueInt64 = int64(binary.LittleEndian.Uint64(valueBytes[:8]))
	} else if len(values) > 0 {
		// Get first value from map
		for _, valueBytes := range values {
			if len(valueBytes) >= 8 {
				valueInt64 = int64(binary.LittleEndian.Uint64(valueBytes[:8]))
				break
			}
		}
	} else {
		return fmt.Errorf("%s: no value found in values map", clientID)
	}

	// Encode int64 value as bytes (little-endian) for storage
	valueBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(valueBytes, uint64(valueInt64))

	// Determine which cluster to send to (hash-based using Sender as key)
	clusterID := p.getClusterForKey(senderKeyStr)
	clusterNodes := p.clusterMap[clusterID]
	if len(clusterNodes) == 0 {
		return fmt.Errorf("no cluster found for key %d", senderKeyInt64)
	}

	// Create transaction
	timestamp := time.Now().UnixNano()
	tx := &bankpb.Transaction{
		Type:   bankpb.Type_TYPE_YCSB_WRITE,
		Sender: senderKeyInt64,
		Table:  table,
		Key:    senderKeyStr,                          // Use Sender as key
		Values: map[string][]byte{"data": valueBytes}, // Store encoded int64 value
	}

	// For insert operations, send to all nodes in the cluster
	response, err := ProcessBenchmarkTransactionToAll(ctx, 0, tx, clusterNodes, timestamp)
	if err != nil {
		return fmt.Errorf("%s: Insert error from cluster %s: %v", clientID, clusterID, err)
	}

	// Check if successful
	if response == nil {
		return fmt.Errorf("%d; no response received from cluster", timestamp)
	}
	if response.Error != "" {
		return fmt.Errorf("%d; Insert error: %s", timestamp, response.Error)
	}

	// Update shard map on success (using Sender as key)
	p.shardMutex.Lock()
	p.shardMap[senderKeyStr] = clusterID
	p.shardMutex.Unlock()

	return nil
}

// Update updates a record through DistributedDB
func (p *DistributedDB) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	clientID := ctx.Value(clientIDKey).(string)

	// Use Sender as the key (int64)
	senderKeyInt64 := int64(clientID[0])
	senderKeyStr := fmt.Sprintf("%d", senderKeyInt64)

	// Encode values
	buf := p.bufPool.Get()
	defer func() {
		p.bufPool.Put(buf)
	}()

	encoded, err := p.r.Encode(buf, values)
	if err != nil {
		return fmt.Errorf("failed to encode values: %v", err)
	}

	// Get cluster from shard map (using Sender as key)
	p.shardMutex.RLock()
	clusterID, found := p.shardMap[senderKeyStr]
	p.shardMutex.RUnlock()

	if !found {
		// Key not in shard map, determine cluster (hash-based using Sender)
		clusterID = p.getClusterForKey(senderKeyStr)
	}

	clusterNodes := p.clusterMap[clusterID]
	if len(clusterNodes) == 0 {
		return fmt.Errorf("no cluster found for key %d", senderKeyInt64)
	}

	timestamp := time.Now().UnixNano()
	tx := &bankpb.Transaction{
		Type:   bankpb.Type_TYPE_YSCB_UPDATE,
		Sender: senderKeyInt64,
		Table:  table,
		Key:    senderKeyStr, // Use Sender as key
		Values: map[string][]byte{"data": encoded},
	}

	// Get leader for this cluster (thread-safe)
	leaderNode := p.getLeader(clusterID, clusterNodes)

	// Send request to the cluster using ProcessBenchmarkTransaction (which has retry logic)
	response, err := ProcessBenchmarkTransaction(ctx, 0, tx, clusterNodes, leaderNode, timestamp)
	if err != nil {
		return fmt.Errorf("%s: Update error from cluster %s: %v", clientID, clusterID, err)
	}

	// Update leader if changed
	if response != nil && response.B != nil && response.B.NodeID != "" {
		p.updateLeaderIfChanged(clusterID, response.B.NodeID)
	}

	// Check if successful
	if response == nil {
		return fmt.Errorf("%d; no response received from cluster", timestamp)
	}
	if response.Error != "" {
		return fmt.Errorf("%d; Update error: %s", timestamp, response.Error)
	}

	// Update shard map if not already set (using Sender as key)
	if !found {
		p.shardMutex.Lock()
		p.shardMap[senderKeyStr] = clusterID
		p.shardMutex.Unlock()
	}

	return nil
}

// Delete deletes a record through DistributedDB
func (p *DistributedDB) Delete(ctx context.Context, table string, key string) error {
	clientID := ctx.Value(clientIDKey).(string)

	// Use Sender as the key (int64)
	senderKeyInt64 := int64(clientID[0])
	senderKeyStr := fmt.Sprintf("%d", senderKeyInt64)

	// Get cluster from shard map (using Sender as key)
	p.shardMutex.RLock()
	clusterID, found := p.shardMap[senderKeyStr]
	p.shardMutex.RUnlock()

	if !found {
		// Key not in shard map, try to determine cluster (hash-based using Sender)
		clusterID = p.getClusterForKey(senderKeyStr)
	}

	clusterNodes := p.clusterMap[clusterID]
	if len(clusterNodes) == 0 {
		return fmt.Errorf("no cluster found for key %d", senderKeyInt64)
	}

	timestamp := time.Now().UnixNano()
	tx := &bankpb.Transaction{
		Type:   bankpb.Type_TYPE_YCSB_DELETE,
		Sender: senderKeyInt64,
		Table:  table,
		Key:    senderKeyStr, // Use Sender as key
	}

	// Get leader for this cluster (thread-safe)
	leaderNode := p.getLeader(clusterID, clusterNodes)

	// Send request to the cluster using ProcessBenchmarkTransaction (which has retry logic)
	response, err := ProcessBenchmarkTransaction(ctx, 0, tx, clusterNodes, leaderNode, timestamp)
	if err != nil {
		return fmt.Errorf("%s: Delete error from cluster %s: %v", clientID, clusterID, err)
	}

	// Update leader if changed
	if response != nil && response.B != nil && response.B.NodeID != "" {
		p.updateLeaderIfChanged(clusterID, response.B.NodeID)
	}

	// Check if successful
	if response == nil {
		return fmt.Errorf("%d; no response received from cluster", timestamp)
	}
	if response.Error != "" {
		return fmt.Errorf("%d; Delete error: %s", timestamp, response.Error)
	}

	// Remove from shard map on success (using Sender as key)
	if found {
		p.shardMutex.Lock()
		delete(p.shardMap, senderKeyStr)
		p.shardMutex.Unlock()
	}

	return nil
}
