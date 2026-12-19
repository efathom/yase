package hnsw

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sort"

	"github.com/efathom/yase/pkg/vector"
)

// SearchBBQ performs Binary Quantized search: fast Hamming-distance traversal
// of the HNSW graph followed by exact float32 rescoring of the top candidates.
// oversample controls how many candidates to retrieve before rescoring (e.g., 3
// means retrieve 3*k candidates via Hamming, then rescore to k).
func (g *Graph) SearchBBQ(queryVec []float32, k int, ef int, oversample int) []Candidate {
	if k <= 0 || len(queryVec) != g.cfg.VecDim {
		return nil
	}
	if !g.cfg.BBQEnabled {
		return g.Search(queryVec, k, ef)
	}
	if oversample < 1 {
		oversample = 1
	}

	g.mu.RLock()
	ep := g.entryPoint.Load()
	maxLvl := g.maxLevel
	g.mu.RUnlock()
	if ep == nil {
		return nil
	}

	// Binary-quantize the query
	queryBin := vector.BinaryQuantize(queryVec)

	// Zero-allocation Hamming distance directly over arena bytes.
	binaryDistFunc := func(id uint32) float32 {
		n := g.getNode(id)
		if n == nil || n.BinaryVectorLen == 0 {
			return math.MaxFloat32
		}
		nodeBytes := g.arena.GetBytes(n.BinaryVectorOffset, n.BinaryVectorLen)
		var dist int
		for i, qWord := range queryBin {
			off := i * 8
			var word uint64
			if off+8 <= len(nodeBytes) {
				word = binary.LittleEndian.Uint64(nodeBytes[off : off+8])
			} else if off < len(nodeBytes) {
				for j, bv := range nodeBytes[off:] {
					word |= uint64(bv) << (j * 8)
				}
			}
			dist += bits.OnesCount64(qWord ^ word)
		}
		return float32(dist)
	}

	currentEP := ep.ID
	for l := maxLvl; l > 0; l-- {
		results := SearchLayer(currentEP, 1, l, g.getEdges, binaryDistFunc)
		if len(results) > 0 {
			currentEP = results[0].ID
		}
	}

	// Bounded search at layer 0 with oversampling
	efBBQ := ef
	if oversample*k > efBBQ {
		efBBQ = oversample * k
	}
	candidates := SearchLayer(currentEP, efBBQ, 0, g.getEdges, binaryDistFunc)

	// Rescore with exact float32 cosine distance
	exactDist := g.distToQuery(queryVec)
	rescored := make([]Candidate, len(candidates))
	for i, c := range candidates {
		rescored[i] = Candidate{ID: c.ID, Distance: exactDist(c.ID)}
	}

	sort.Slice(rescored, func(i, j int) bool {
		return rescored[i].Distance < rescored[j].Distance
	})

	if len(rescored) > k {
		rescored = rescored[:k]
	}
	return rescored
}
