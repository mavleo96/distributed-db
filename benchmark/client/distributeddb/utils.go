package distributeddb

import (
	"crypto/sha256"

	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	log "github.com/sirupsen/logrus"
)

// updateLeaderIfChanged updates the leader map if the response indicates a new leader
func (p *DistributedDB) updateLeaderIfChanged(clusterID string, responseLeaderNodeID string) {
	if responseLeaderNodeID == "" {
		return
	}
	p.leaderMutex.Lock()
	defer p.leaderMutex.Unlock()
	currentLeader := p.leaderMap[clusterID]
	if currentLeader != responseLeaderNodeID {
		p.leaderMap[clusterID] = responseLeaderNodeID
		log.Infof("Leader updated for cluster %s: %s -> %s", clusterID, currentLeader, responseLeaderNodeID)
	}
}

// getLeader gets the leader for a cluster (thread-safe)
func (p *DistributedDB) getLeader(clusterID string, clusterNodes models.NodeMap) string {
	p.leaderMutex.RLock()
	defer p.leaderMutex.RUnlock()
	leaderNode := p.leaderMap[clusterID]
	if leaderNode == "" {
		leaderNode = utils.Min(utils.Keys(clusterNodes))
	}
	return leaderNode
}

// getClusterForKey determines which cluster a key should be assigned to (hash-based)
func (p *DistributedDB) getClusterForKey(key string) string {
	// Use hash of key to determine cluster
	h := sha256.Sum256([]byte(key))
	clusterIDs := utils.Keys(p.clusterMap)
	if len(clusterIDs) == 0 {
		return ""
	}
	// Use hash to select cluster
	index := int(h[0]) % len(clusterIDs)
	return clusterIDs[index]
}
