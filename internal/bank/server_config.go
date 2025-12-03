package bank

import (
	"sync"
)

// BankConfig is the configuration for the server
type BankConfig struct {
	mutex sync.RWMutex
	alive bool
}

// GetAlive gets the alive status of the server
func (c *BankConfig) GetAlive() bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.alive
}

// SetAlive sets the alive status of the server
func (c *BankConfig) SetAlive(alive bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.alive = alive
}

// CreateBankConfig creates a new bank config
func CreateBankConfig() *BankConfig {
	return &BankConfig{
		mutex: sync.RWMutex{},
		alive: true,
	}
}
