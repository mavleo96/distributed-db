package paxos

import (
	"sync"
	"time"
)

const (
	minBackupTimeout = time.Duration(250 * time.Millisecond)
	maxBackupTimeout = time.Duration(400 * time.Millisecond)
	prepareTimeout   = time.Duration(250 * time.Millisecond)
	K                = 10 // check point interval
)

// PaxosConfig is the configuration for the server
type PaxosConfig struct {
	mutex sync.RWMutex
	Alive bool
	F     int64
	K     int64
}

// CreatePaxosConfig creates a new paxos config
func CreatePaxosConfig(n int64, k int64) *PaxosConfig {
	return &PaxosConfig{
		mutex: sync.RWMutex{},
		Alive: true,
		F:     (n - 1) / 2,
		K:     k,
	}
}
