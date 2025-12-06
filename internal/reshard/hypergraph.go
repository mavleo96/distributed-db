package reshard

type HyperGraph struct {
	Vertices map[int64][]int
	Edges    map[int]HyperEdge
}

type HyperEdge struct {
	Vertices []int64
	Weight   int
}

func (h *HyperGraph) Init(vertices []int64, edges [][]int64, weights []int) {
	h.Vertices = make(map[int64][]int)
	h.Edges = make(map[int]HyperEdge)
	for _, vertex := range vertices {
		h.Vertices[vertex] = make([]int, 0)
	}
	for i, edge := range edges {
		h.Edges[i] = HyperEdge{Vertices: edge, Weight: weights[i]}
		for _, vertex := range edge {
			h.Vertices[vertex] = append(h.Vertices[vertex], i)
		}
	}
}
