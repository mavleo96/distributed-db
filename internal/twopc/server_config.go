package twopc

import (
	"sync"
)

// TwoPCConfig is the configuration for the server
type TwoPCConfig struct {
	mutex sync.RWMutex
	Alive bool
}

// CreateTwoPCConfig creates a new two pc config
func CreateTwoPCConfig() *TwoPCConfig {
	return &TwoPCConfig{
		mutex: sync.RWMutex{},
		Alive: true,
	}
}
