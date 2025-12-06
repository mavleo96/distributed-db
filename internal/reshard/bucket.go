package reshard

import "github.com/mavleo96/2pc-mavleo96/internal/utils"

type gainBuckets struct {
	buckets map[int]utils.Set[int64]
	maxGain *int // pointer to cached max; nil if unknown
}

func newGainBuckets() *gainBuckets {
	return &gainBuckets{
		buckets: make(map[int]utils.Set[int64]),
		maxGain: nil,
	}
}

func (gb *gainBuckets) insert(v int64, gain int) {
	set, ok := gb.buckets[gain]
	if !ok {
		set = utils.NewSet[int64]()
		gb.buckets[gain] = set
	}
	set.Add(v)
	// update maxGain
	if gb.maxGain == nil || gain > *gb.maxGain {
		g := gain
		gb.maxGain = &g
	}
}

func (gb *gainBuckets) remove(v int64, gain int) {
	if set, ok := gb.buckets[gain]; ok {
		set.Remove(v)
		if set.Len() == 0 {
			delete(gb.buckets, gain)
			// invalidate cached max if it was this gain
			if gb.maxGain != nil && *gb.maxGain == gain {
				gb.maxGain = nil
			}
		}
	}
}

func (gb *gainBuckets) popMax() (int64, int, bool) {
	if gb.maxGain == nil {
		// find max
		if len(gb.buckets) == 0 {
			return 0, 0, false
		}
		max := -1 << 60
		for g := range gb.buckets {
			if g > max {
				max = g
			}
		}
		gb.maxGain = &max
	}
	if gb.maxGain == nil {
		return 0, 0, false
	}
	max := *gb.maxGain
	set := gb.buckets[max]
	// pick arbitrary element from set
	for v := range set {
		// remove and return
		set.Remove(v)
		if set.Len() == 0 {
			delete(gb.buckets, max)
			gb.maxGain = nil
		}
		return v, max, true
	}
	// empty; shouldn't happen
	delete(gb.buckets, max)
	gb.maxGain = nil
	return 0, 0, false
}

func (gb *gainBuckets) isEmpty() bool {
	return len(gb.buckets) == 0
}
