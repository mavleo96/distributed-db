package timer

import (
	"crypto/rand"
	"math/big"
	"time"
)

// randomTimeout returns a random timeout between min and max
func randomTimeout(min time.Duration, max time.Duration) (time.Duration, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(max.Milliseconds()-min.Milliseconds()))
	return time.Duration(n.Int64()+min.Milliseconds()) * time.Millisecond, err
}
