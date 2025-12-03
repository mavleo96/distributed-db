package paxos

import (
	"sync"
	"time"

	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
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
	mutex  sync.RWMutex
	config interfaces.ConfigInterface
	N      int64
	F      int64
	K      int64
}

// SetAlive sets the alive status of the server
func (c *PaxosConfig) SetAlive(alive bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.config.SetAlive(alive)
}

// GetAlive gets the alive status of the server
func (c *PaxosConfig) GetAlive() bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.config.GetAlive()
}

// CreatePaxosConfig creates a new paxos config
func CreatePaxosConfig(parentConfig interfaces.ConfigInterface, n int64, k int64) *PaxosConfig {
	return &PaxosConfig{
		mutex:  sync.RWMutex{},
		config: parentConfig,
		N:      n,
		F:      (n - 1) / 2,
		K:      k,
	}
}
