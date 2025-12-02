package paxos

import (
	"sync"
	"time"
)

const (
	// minBackupTimeout = time.Duration(100 * time.Millisecond)
	// maxBackupTimeout = time.Duration(200 * time.Millisecond)
	// prepareTimeout   = time.Duration(150 * time.Millisecond)
	// K                = 30 // check point interval
	minBackupTimeout = time.Duration(300 * time.Millisecond)
	maxBackupTimeout = time.Duration(600 * time.Millisecond)
	prepareTimeout   = time.Duration(400 * time.Millisecond)
	K                = 100 // check point interval
)

// PaxosConfig is the configuration for the server
type PaxosConfig struct {
	mutex sync.RWMutex
	Alive bool
	N     int64
	F     int64
	K     int64
}

// CreatePaxosConfig creates a new paxos config
func CreatePaxosConfig(n int64, k int64) *PaxosConfig {
	return &PaxosConfig{
		mutex: sync.RWMutex{},
		Alive: true,
		N:     n,
		F:     (n - 1) / 2,
		K:     k,
	}
}
