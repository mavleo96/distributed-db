package bank

import (
	"sync"
)

// BankConfig is the configuration for the server
type BankConfig struct {
	mutex sync.RWMutex
	Alive bool
}

// CreateBankConfig creates a new bank config
func CreateBankConfig() *BankConfig {
	return &BankConfig{
		mutex: sync.RWMutex{},
		Alive: true,
	}
}
