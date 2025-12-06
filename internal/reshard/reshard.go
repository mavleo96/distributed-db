package reshard

import (
	"fmt"
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

const N = 100

func CreateReshardingInputs(shardMap map[int64]string, transactions []*bankpb.Transaction) (*HyperGraph, []string) {
	// Unique partitions
	partitions := utils.NewSet(utils.Values(shardMap)...)

	// Convert transactions to edges
	edges := make([][]int64, 0)
	weights := make([]int, 0)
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
		found := false
		for i, e := range edges {
			if slices.Equal(e, edge) {
				found = true
				weights[i]++
				break
			}
		}
		if !found {
			edges = append(edges, edge)
			weights = append(weights, 1)
		}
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
	h, groupIds := CreateReshardingInputs(shardMap, transactions)
	fmt.Println("Group IDs:", groupIds)
	fmt.Println("Hypergraph:", h)
	fmt.Println("Shard map:", shardMap)
	newShardMap := Optimize(h, shardMap, groupIds, N)
	fmt.Printf("New shard map: %v\n", newShardMap)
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
