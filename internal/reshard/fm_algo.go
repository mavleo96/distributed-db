package reshard

import (
	"maps"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
)

// moveRecord stores a committed move and its cut delta
type moveRecord struct {
	Vertex int64
	From   string
	To     string
	Delta  int
}

// Optimize the partition mapping P using the FM algorithm for n-times.
// Stops early if no improvement is made in consecutive passes.
func Optimize(h *HyperGraph, P map[int64]string, groupIds []string, n int) map[int64]string {
	prevCut := computeCut(h, P)
	noImprovementCount := 0
	maxNoImprovement := 3 // Stop after 3 passes with no improvement

	for i := 0; i < n; i++ {
		P = singlePassFMAlgo(h, P, groupIds)
		currentCut := computeCut(h, P)

		if currentCut < prevCut {
			// Improvement made, reset counter
			noImprovementCount = 0
			prevCut = currentCut
		} else {
			// No improvement
			noImprovementCount++
			if noImprovementCount >= maxNoImprovement {
				// Early termination
				break
			}
		}
	}
	return P
}

// Single-pass FM algorithm
func singlePassFMAlgo(h *HyperGraph, P map[int64]string, groupIds []string) map[int64]string {
	// copy mapping & local state so we can rollback easily
	Pcopy := maps.Clone(P)

	// per-edge part counts
	partCounts := buildEdgePartCounts(h, Pcopy)

	// compute initial cut
	currentCut := computeCut(h, Pcopy)

	// Track partition sizes for balance constraints
	partSizes := make(map[string]int)
	for _, part := range Pcopy {
		partSizes[part]++
	}

	// Calculate target partition size (equal distribution)
	totalVertices := len(Pcopy)
	var targetSize, maxSize, minSize int
	if len(groupIds) > 0 {
		targetSize = totalVertices / len(groupIds)
		// Allow 2% imbalance tolerance
		maxSize = int(float64(targetSize) * 1.02)
		minSize = int(float64(targetSize) * 0.98)
	} else {
		// No partitions, no balance constraints needed
		targetSize = totalVertices
		maxSize = totalVertices
		minSize = 0
	}

	locked := make(map[int64]bool)
	bestTarget := make(map[int64]string)
	bestGain := make(map[int64]int)
	// track which gain each vertex currently sits in (for removals)
	vertexGain := make(map[int64]int)

	// build initial gains
	gb := newGainBuckets()
	for v := range h.Vertices {
		// Only consider vertices that appear in at least one edge (transaction)
		// Vertices with no edges should stay in their original partition
		if len(h.Vertices[v]) == 0 {
			// Lock vertices with no edges - they don't participate in transactions
			locked[v] = true
			continue
		}
		// Only consider vertices that are in cross-partition edges
		// (edges that span multiple partitions benefit from resharding)
		hasCrossPartitionEdge := false
		for _, eid := range h.Vertices[v] {
			edge, ok := h.Edges[eid]
			if !ok {
				continue
			}
			// Check if this edge spans multiple partitions
			edgeParts := utils.NewSet[string]()
			for _, u := range edge.Vertices {
				edgeParts.Add(Pcopy[u])
			}
			if edgeParts.Len() > 1 {
				hasCrossPartitionEdge = true
				break
			}
		}
		if !hasCrossPartitionEdge {
			// Vertex is only in intra-partition edges, no need to move
			locked[v] = true
			continue
		}
		best_t, best_g := computeBestTargetGainForVertex(v, h, Pcopy, groupIds, partCounts)
		bestTarget[v] = best_t
		bestGain[v] = best_g
		vertexGain[v] = best_g
		// insert into buckets (no balance constraints here)
		gb.insert(v, best_g)
	}

	moveList := make([]moveRecord, 0, len(Pcopy))
	bestCut := currentCut
	bestPrefix := 0

	// main loop
	for !gb.isEmpty() {
		v, g, ok := gb.popMax()
		if !ok {
			break
		}
		// popped vertex may have outdated gain if vertexGain differs
		if vertexGain[v] != g {
			// stale entry => skip
			continue
		}
		if locked[v] {
			continue
		}

		t := bestTarget[v]
		oldPart := Pcopy[v]
		if t == oldPart {
			// no-op: best target is current partition
			locked[v] = true
			continue
		}

		// Check balance constraints before allowing move
		// Allow moves that improve balance (from large to small partition)
		// Block moves that worsen balance significantly
		newSourceSize := partSizes[oldPart] - 1
		newTargetSize := partSizes[t] + 1

		// Block if target would exceed max size
		if newTargetSize > maxSize {
			locked[v] = true
			continue
		}
		// Block if source would go below min size AND target is already at or above target size
		// (unless source is already too large, in which case allow the move)
		if newSourceSize < minSize && partSizes[t] >= targetSize && partSizes[oldPart] <= maxSize {
			locked[v] = true
			continue
		}

		// commit move v: oldPart -> t
		Pcopy[v] = t
		locked[v] = true

		// Update partition sizes
		partSizes[oldPart]--
		partSizes[t]++

		// update per-edge counts & compute cut delta
		delta := 0
		for _, eid := range h.Vertices[v] {
			edge, ok := h.Edges[eid]
			if !ok {
				// Skip invalid edge ID (data inconsistency)
				continue
			}
			counts, ok := partCounts[eid]
			if !ok {
				// Skip if edge not in partCounts (shouldn't happen, but be safe)
				continue
			}
			// compute old lambda
			oldLambda := lambdaFromCounts(counts)
			// update counts (decrement oldPart, increment t)
			counts[oldPart]--
			if counts[oldPart] == 0 {
				// keep zero entry (map can have 0)
			}
			counts[t]++
			newLambda := lambdaFromCounts(counts)
			// change in cost = w * (newLambda - oldLambda)
			delta += edge.Weight * (newLambda - oldLambda)
		}
		// currentCut increases by delta (delta may be negative)
		currentCut += delta

		// record move
		moveList = append(moveList, moveRecord{Vertex: v, From: oldPart, To: t, Delta: delta})

		// update neighbors' gains (recompute fully for simplicity)
		for _, eid := range h.Vertices[v] {
			e, ok := h.Edges[eid]
			if !ok {
				// Skip invalid edge ID (data inconsistency)
				continue
			}
			for _, u := range e.Vertices {
				if u == v {
					continue
				}
				if locked[u] {
					continue
				}
				// recompute best target & gain for u
				bt, bg := computeBestTargetGainForVertex(u, h, Pcopy, groupIds, partCounts)
				// update buckets: remove old then insert new
				oldg := vertexGain[u]
				// remove from old bucket if present
				if _, ok := gb.buckets[oldg]; ok {
					// attempt removal; safe even if not present
					gb.remove(u, oldg)
				}
				// set new
				bestTarget[u] = bt
				bestGain[u] = bg
				vertexGain[u] = bg
				gb.insert(u, bg)
			}
		}

		// track best prefix
		if currentCut < bestCut {
			bestCut = currentCut
			bestPrefix = len(moveList)
		}
	}

	// rollback moves beyond bestPrefix
	for i := len(moveList) - 1; i >= bestPrefix; i-- {
		m := moveList[i]
		// undo: move Vertex from To back to From
		// reverse per-edge count updates
		for _, eid := range h.Vertices[m.Vertex] {
			counts, ok := partCounts[eid]
			if !ok {
				// Skip if edge not in partCounts (shouldn't happen, but be safe)
				continue
			}
			// we previously moved From->To; now revert
			counts[m.To]--
			counts[m.From]++
		}
		// revert mapping
		Pcopy[m.Vertex] = m.From
		// revert partition sizes
		partSizes[m.To]--
		partSizes[m.From]++
		// revert currentCut
		currentCut -= m.Delta
	}
	// after rollback, currentCut == bestCut

	return Pcopy
}

// buildEdgePartCounts returns map[edgeId]map[part]count
func buildEdgePartCounts(h *HyperGraph, P map[int64]string) map[int]map[string]int {
	counts := make(map[int]map[string]int, len(h.Edges))
	for eid, e := range h.Edges {
		m := make(map[string]int)
		for _, v := range e.Vertices {
			part := P[v]
			m[part]++
		}
		counts[eid] = m
	}
	return counts
}

// lambdaFromCounts computes lambda (number of distinct non-zero part counts) for an edge
func lambdaFromCounts(m map[string]int) int {
	l := 0
	for _, c := range m {
		if c > 0 {
			l++
		}
	}
	return l
}

// computeBestTargetGainForVertex: brute-force over groupIds
// returns bestTarget (part) and bestGain (integer)
func computeBestTargetGainForVertex(v int64, h *HyperGraph, P map[int64]string, groupIds []string, partCounts map[int]map[string]int) (string, int) {
	curPart := P[v]
	bestG := -1 << 60
	bestT := curPart
	// for each possible target
	for _, t := range groupIds {
		if t == curPart {
			continue
		}
		gain := 0
		for _, eid := range h.Vertices[v] {
			edge, ok := h.Edges[eid]
			if !ok {
				// Skip invalid edge ID (data inconsistency)
				continue
			}
			counts, ok := partCounts[eid]
			if !ok {
				// Skip if edge not in partCounts (shouldn't happen, but be safe)
				continue
			}
			// compute effect of removing v from curPart and adding to t
			removeEffect := 0
			addEffect := 0
			if counts[curPart] == 1 {
				removeEffect = 1
			}
			if counts[t] == 0 {
				addEffect = 1
			}
			// newLambda = oldLambda - removeEffect + addEffect
			// change in cost = w*(newLambda - oldLambda) = w*(-removeEffect + addEffect)
			// gain = - change_in_cost = w*(removeEffect - addEffect)
			gain += edge.Weight * (removeEffect - addEffect)
		}
		if gain > bestG {
			bestG = gain
			bestT = t
		}
	}
	// if no candidate target (single group), return same part with zero gain
	if bestG == -1<<60 {
		return curPart, 0
	}
	return bestT, bestG
}

// computeCut computes the cut cost (sum of edge weights * (lambda - 1))
func computeCut(h *HyperGraph, P map[int64]string) int {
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
