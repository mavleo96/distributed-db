package reshard

import (
	"fmt"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

const N = 10 // Reduced from 100 for better performance

func CreateReshardingInputs(shardMap map[int64]string, transactions []*bankpb.Transaction) (*HyperGraph, []string) {
	// Unique partitions
	partitions := utils.NewSet(utils.Values(shardMap)...)

	// Convert transactions to edges using map for O(1) lookup
	edgeMap := make(map[string]int) // key: edge string representation, value: weight
	edgeList := make([][]int64, 0)

	for _, transaction := range transactions {
		edge := make([]int64, 0)
		switch transaction.Type {
		case bankpb.Type_TYPE_SEND:
			edge = append(edge, transaction.Sender)
			edge = append(edge, transaction.Receiver)
		case bankpb.Type_TYPE_READ:
			edge = append(edge, transaction.Sender)
		default:
			continue
		}
		slices.Sort(edge)

		// Create a string key for the edge
		key := edgeKey(edge)
		edgeMap[key]++

		// Only add to list if this is the first occurrence
		if edgeMap[key] == 1 {
			edgeList = append(edgeList, edge)
		}
	}

	// Convert map to edges and weights arrays
	edges := make([][]int64, 0, len(edgeList))
	weights := make([]int, 0, len(edgeList))
	for _, edge := range edgeList {
		key := edgeKey(edge)
		edges = append(edges, edge)
		weights = append(weights, edgeMap[key])
	}

	// Vertices
	vertices := utils.Keys(shardMap)

	// Initialize hypergraph
	h := &HyperGraph{}
	h.Init(vertices, edges, weights)

	return h, partitions.Elements()
}

// Reshard creates a new shard map by optimizing the given shard map for the given transactions.
func Reshard(shardMap map[int64]string, transactions []*bankpb.Transaction) map[int64]string {
	if len(transactions) == 0 {
		// No transactions, return a copy of the original shard map
		newShardMap := make(map[int64]string)
		for k, v := range shardMap {
			newShardMap[k] = v
		}
		return newShardMap
	}

	h, groupIds := CreateReshardingInputs(shardMap, transactions)
	newShardMap := Optimize(h, shardMap, groupIds, N)

	// Ensure all vertices from original shardMap are preserved
	// (in case some weren't processed by the algorithm)
	for vertex, partition := range shardMap {
		if _, exists := newShardMap[vertex]; !exists {
			newShardMap[vertex] = partition
		}
	}

	return newShardMap
}

// ComputeChangesInPartitionMapping computes the changes in the partition mapping.
func ComputeChangesInPartitionMapping(oldShardMap map[int64]string, newShardMap map[int64]string) map[int64][]string {
	changes := make(map[int64][]string)
	for vertex, oldPartition := range oldShardMap {
		if newPartition, ok := newShardMap[vertex]; ok && oldPartition != newPartition {
			changes[vertex] = []string{oldPartition, newPartition}
		}
	}
	return changes
}

// edgeKey creates a string key from an edge for use in maps
func edgeKey(edge []int64) string {
	if len(edge) == 0 {
		return ""
	}
	key := fmt.Sprintf("%d", edge[0])
	for i := 1; i < len(edge); i++ {
		key += fmt.Sprintf(",%d", edge[i])
	}
	return key
}
