package utils

import (
	"cmp"

	cpb "github.com/mavleo96/2pc-mavleo96/pb/common"
)

// CompareBallotNumbers compares two ballot numbers
func CompareBallotNumbers(x *cpb.BallotNumber, y *cpb.BallotNumber) int {
	if x.N == y.N {
		return cmp.Compare(x.NodeID, y.NodeID)
	}
	return cmp.Compare(x.N, y.N)
}
