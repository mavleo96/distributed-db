package twopc

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	log "github.com/sirupsen/logrus"
)

// PeerClusterTracker tracks the leader of each cluster
type PeerClusterTracker struct {
	mutex        sync.RWMutex
	leaderMap    map[string]string // clusterID -> leaderID
	peerClusters models.ClusterNodeMap
}

// GetLeader returns the leader of a cluster
func (c *PeerClusterTracker) GetLeader(clusterID string) *models.Node {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.peerClusters[clusterID][c.leaderMap[clusterID]]
}

// SetLeader sets the leader of a cluster
func (c *PeerClusterTracker) SetLeader(clusterID string, leaderID string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.leaderMap[clusterID] = leaderID
}

// GetNodes returns the nodes of a cluster
func (c *PeerClusterTracker) GetNodes(clusterID string) models.NodeMap {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.peerClusters[clusterID]
}

// Reset resets the peer cluster tracker
func (c *PeerClusterTracker) Reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	// Reset the leader map with leader as node with smallest ID
	for clusterID := range c.leaderMap {
		c.leaderMap[clusterID] = utils.Min(utils.Keys(c.peerClusters[clusterID]))
	}
	log.Infof("[PeerClusterTracker] Reset leader map: %v", c.leaderMap)
}

// CreatePeerClusterTracker creates a new peer cluster tracker
func CreatePeerClusterTracker(peerClusters models.ClusterNodeMap) *PeerClusterTracker {
	// Initialize the leader map with the leader of each cluster as node with smallest ID
	leaderMap := make(map[string]string)
	for clusterID, nodes := range peerClusters {
		leaderMap[clusterID] = utils.Min(utils.Keys(nodes))
	}
	log.Infof("[PeerClusterTracker] Created leader map: %v", leaderMap)
	return &PeerClusterTracker{
		leaderMap:    leaderMap,
		peerClusters: peerClusters,
	}
}
