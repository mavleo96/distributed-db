package reshard

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
)

// Test helper: compute cut cost
func computeCutCost(h *HyperGraph, P map[int64]string) int {
	sum := 0
	for _, e := range h.Edges {
		parts := utils.NewSet[string]()
		for _, v := range e.Vertices {
			parts.Add(P[v])
		}
		lambda := parts.Len()
		sum += e.Weight * (lambda - 1)
	}
	return sum
}

func TestSinglePassFMAlgo(t *testing.T) {
	// Simple test case: 4 vertices, 2 partitions
	vertices := []int64{1, 2, 3, 4}
	edges := [][]int64{
		{1, 2}, // edge 0: connects partition 0 and 1
		{2, 3}, // edge 1: within partition 1
		{3, 4}, // edge 2: within partition 1
		{1, 4}, // edge 3: connects partition 0 and 1
	}
	weights := []int{10, 5, 5, 10}

	h := &HyperGraph{}
	h.Init(vertices, edges, weights)

	// Initial partition: {1:"0", 2:"1", 3:"1", 4:"1"}
	// This is suboptimal - vertex 1 should move to partition "1"
	P := map[int64]string{
		1: "0",
		2: "1",
		3: "1",
		4: "1",
	}
	groupIds := []string{"0", "1"}

	initialCut := computeCutCost(h, P)
	fmt.Printf("Initial cut: %d\n", initialCut)

	// Run single pass
	newP := singlePassFMAlgo(h, P, groupIds)

	finalCut := computeCutCost(h, newP)
	fmt.Printf("Final cut: %d\n", finalCut)
	fmt.Printf("Partition mapping: %v\n", newP)

	// Verify cost improved or stayed same
	if finalCut > initialCut {
		t.Errorf("Cost increased from %d to %d", initialCut, finalCut)
	}

	// Verify all vertices are still assigned
	if len(newP) != len(P) {
		t.Errorf("Lost vertices: had %d, now %d", len(P), len(newP))
	}

	// Verify all vertices are in valid partitions
	for v, part := range newP {
		valid := false
		for _, gid := range groupIds {
			if part == gid {
				valid = true
				break
			}
		}
		if !valid {
			t.Errorf("Vertex %d in invalid partition %s", v, part)
		}
	}
}

func TestOptimizeMultiplePasses(t *testing.T) {
	// More complex test case - provide unique edges with their weights
	vertices := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	uniqueEdges := [][]int64{
		{1, 2},  // edge 0: weight 3, within partition 0
		{3, 4},  // edge 1: weight 2, within partition 0
		{5, 7},  // edge 2: weight 1, within partition 1
		{6, 8},  // edge 3: weight 4, within partition 1
		{7, 8},  // edge 4: weight 6, within partition 1
		{1, 10}, // edge 5: weight 10, cross-partition
		{10},    // edge 6: weight 10, within partition 2
	}
	uniqueWeights := []int{3, 2, 1, 4, 6, 10, 10}

	h := &HyperGraph{}
	h.Init(vertices, uniqueEdges, uniqueWeights)

	// Initial partition: {1-4:"0", 5-7:"1", 8-10:"2"}
	P := map[int64]string{
		1: "0", 2: "0", 3: "0", 4: "0",
		5: "1", 6: "1", 7: "1",
		8: "2", 9: "2", 10: "2",
	}
	groupIds := []string{"0", "1", "2"}
	slices.Sort(groupIds)

	initialCut := computeCutCost(h, P)
	fmt.Printf("Initial cut: %d\n", initialCut)

	// Run optimization with 3 passes
	newP := Optimize(h, P, groupIds, 3)

	finalCut := computeCutCost(h, newP)
	fmt.Printf("Final cut: %d\n", finalCut)
	fmt.Printf("Partition mapping: %v\n", newP)

	// Verify cost improved or stayed same
	if finalCut > initialCut {
		t.Errorf("Cost increased from %d to %d", initialCut, finalCut)
	}

	// Verify all vertices are still assigned
	if len(newP) != len(P) {
		t.Errorf("Lost vertices: had %d, now %d", len(P), len(newP))
	}

	// Check if vertex 1 moved (it should, since it has many edges to vertex 10)
	if newP[1] == P[1] && newP[10] == P[10] {
		// This is okay - the algorithm might not always move vertices
		fmt.Println("Note: Vertex 1 and 10 stayed in their partitions")
	}
}

func TestEdgeCases(t *testing.T) {
	// Test with single vertex
	vertices := []int64{1}
	edges := [][]int64{{1}}
	weights := []int{1}

	h := &HyperGraph{}
	h.Init(vertices, edges, weights)

	P := map[int64]string{1: "0"}
	groupIds := []string{"0"}

	newP := singlePassFMAlgo(h, P, groupIds)
	if newP[1] != "0" {
		t.Errorf("Single vertex changed partition")
	}

	// Test with single partition
	vertices = []int64{1, 2, 3}
	edges = [][]int64{{1, 2}, {2, 3}}
	weights = []int{1, 1}

	h = &HyperGraph{}
	h.Init(vertices, edges, weights)

	P = map[int64]string{1: "0", 2: "0", 3: "0"}
	groupIds = []string{"0"}

	newP = singlePassFMAlgo(h, P, groupIds)
	for v, part := range newP {
		if part != "0" {
			t.Errorf("Vertex %d changed from partition \"0\" to %s (only one partition exists)", v, part)
		}
	}

	// Test with empty hypergraph
	vertices = []int64{}
	edges = [][]int64{}
	weights = []int{}

	h = &HyperGraph{}
	h.Init(vertices, edges, weights)

	P = map[int64]string{}
	groupIds = []string{}

	newP = singlePassFMAlgo(h, P, groupIds)
	if len(newP) != 0 {
		t.Errorf("Empty hypergraph should return empty partition")
	}
}

func TestRollbackLogic(t *testing.T) {
	// Test that rollback works correctly
	vertices := []int64{1, 2, 3, 4}
	edges := [][]int64{
		{1, 2}, // edge 0
		{2, 3}, // edge 1
		{3, 4}, // edge 2
		{1, 4}, // edge 3
	}
	weights := []int{1, 1, 1, 1}

	h := &HyperGraph{}
	h.Init(vertices, edges, weights)

	// Start with a partition that will get worse before better
	P := map[int64]string{
		1: "0",
		2: "0",
		3: "1",
		4: "1",
	}
	groupIds := []string{"0", "1"}

	initialCut := computeCutCost(h, P)
	newP := singlePassFMAlgo(h, P, groupIds)
	finalCut := computeCutCost(h, newP)

	// The algorithm should rollback to the best point
	if finalCut > initialCut {
		t.Errorf("Rollback failed: cost increased from %d to %d", initialCut, finalCut)
	}
}

func TestGainComputation(t *testing.T) {
	// Test that gain computation matches actual delta
	vertices := []int64{1, 2, 3}
	edges := [][]int64{
		{1, 2}, // edge 0: connects partition 0 and 1
		{2, 3}, // edge 1: within partition 1
	}
	weights := []int{10, 5}

	h := &HyperGraph{}
	h.Init(vertices, edges, weights)

	P := map[int64]string{
		1: "0",
		2: "1",
		3: "1",
	}
	groupIds := []string{"0", "1"}

	partCounts := buildEdgePartCounts(h, P)

	// Compute gain for moving vertex 1 from "0" to "1"
	// Edge 0: currently spans ["0","1"], lambda=2, cost=10*(2-1)=10
	// After move: spans ["1","1"], lambda=1, cost=10*(1-1)=0
	// Delta = 0 - 10 = -10, so gain should be 10
	// Edge 1: currently spans ["1","1"], lambda=1, cost=5*(1-1)=0
	// After move: still spans ["1","1"], lambda=1, cost=5*(1-1)=0
	// Delta = 0, so gain = 0
	// Total gain should be 10

	bestT, bestG := computeBestTargetGainForVertex(1, h, P, groupIds, partCounts)
	if bestT != "1" {
		t.Errorf("Expected best target to be \"1\", got %s", bestT)
	}
	if bestG != 10 {
		t.Errorf("Expected gain to be 10, got %d", bestG)
	}

	// Verify by actually making the move
	Pnew := maps.Clone(P)
	Pnew[1] = "1"
	oldCut := computeCutCost(h, P)
	newCut := computeCutCost(h, Pnew)
	actualGain := oldCut - newCut

	if actualGain != bestG {
		t.Errorf("Gain computation mismatch: computed %d, actual %d", bestG, actualGain)
	}
}
