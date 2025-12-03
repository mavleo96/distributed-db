package twopc

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/interfaces"
)

// TwoPCConfig is the configuration for the server
type TwoPCConfig struct {
	mutex  sync.RWMutex
	config interfaces.ConfigInterface
}

// GetAlive gets the alive status of the server
func (c *TwoPCConfig) GetAlive() bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.config.GetAlive()
}

// SetAlive sets the alive status of the server
func (c *TwoPCConfig) SetAlive(alive bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.config.SetAlive(alive)
}

// CreateTwoPCConfig creates a new two pc config
func CreateTwoPCConfig(parentConfig interfaces.ConfigInterface) *TwoPCConfig {
	return &TwoPCConfig{
		mutex:  sync.RWMutex{},
		config: parentConfig,
	}
}
