package hnsw

import "sort"

// SelectNeighborsHeuristic implements Algorithm 4 from the HNSW paper.
// It selects up to maxNeighbors from candidates that promote graph diversity
// by preferring candidates that are closer to the base than to any already-selected
// neighbor (long-range navigability).
//
// distFunc(a, b uint32) returns the distance between two node IDs.
func SelectNeighborsHeuristic(baseID uint32, candidates []Candidate, maxNeighbors int, distFunc func(a, b uint32) float32) []Candidate {
	if maxNeighbors <= 0 {
		return nil
	}

	// Filter out self-loops (c.ID == baseID) before selection.
	var filtered []Candidate
	hasSelf := false
	for _, c := range candidates {
		if c.ID == baseID {
			hasSelf = true
			break
		}
	}
	if hasSelf {
		filtered = make([]Candidate, 0, len(candidates)-1)
		for _, c := range candidates {
			if c.ID != baseID {
				filtered = append(filtered, c)
			}
		}
	} else {
		filtered = candidates
	}

	if len(filtered) <= maxNeighbors {
		return filtered
	}

	// Sort candidates by distance ascending (closest first)
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].Distance < filtered[j].Distance
	})

	selected := make([]Candidate, 0, maxNeighbors)
	discarded := make([]Candidate, 0)

	for _, c := range filtered {
		if len(selected) >= maxNeighbors {
			break
		}
		// Accept if candidate is closer to base than to any already-selected neighbor
		good := true
		for _, s := range selected {
			distToSelected := distFunc(c.ID, s.ID)
			if distToSelected < c.Distance {
				good = false
				break
			}
		}
		if good {
			selected = append(selected, c)
		} else {
			discarded = append(discarded, c)
		}
	}

	// Backfill from discards if we haven't reached maxNeighbors
	for _, d := range discarded {
		if len(selected) >= maxNeighbors {
			break
		}
		selected = append(selected, d)
	}

	return selected
}
