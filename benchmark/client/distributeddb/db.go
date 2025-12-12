package distributeddb

import (
	"context"
	"fmt"
	"sync"

	"github.com/magiconair/properties"
	"github.com/mavleo96/2pc-mavleo96/internal/appconfig"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

// DistributedDB represents a Distributed database
type DistributedDB struct {
	p           *properties.Properties
	mutex       sync.Mutex
	clusterMap  models.ClusterNodeMap
	nodeMap     models.NodeMap
	leaderMap   map[string]string // clusterID -> leader nodeID
	leaderMutex sync.RWMutex      // protects leaderMap
	shardMap    map[string]string // key -> clusterID
	shardMutex  sync.RWMutex      // protects shardMap
	nodeIDs     []string
	f           int // fault tolerance: number of faulty nodes we can tolerate
	r           *util.RowCodec
	bufPool     *util.BufPool
}

// DistributedDBCreator implements ycsb.DBCreator
type DistributedDBCreator struct{}

// Create creates a new DistributedDB instance
func (c *DistributedDBCreator) Create(props *properties.Properties) (ycsb.DB, error) {
	// Read from config file
	cfg, err := appconfig.ParseSystemConfig("./configs/config.yaml")
	if err != nil {
		return nil, fmt.Errorf("failed to parse config: %v", err)
	}

	// Get cluster map to extract node IDs
	clusterMap, err := appconfig.GetClusterMap(cfg.Nodes)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster map: %v", err)
	}
	nodeMap, err := appconfig.ClusterMapToMasterNodeMap(clusterMap)
	if err != nil {
		return nil, fmt.Errorf("failed to get node map: %v", err)
	}
	// Initialize leader map
	leaderMap := make(map[string]string)
	for clusterID, clusterNodes := range clusterMap {
		leader := utils.Min(utils.Keys(clusterNodes))
		leaderMap[clusterID] = leader
	}

	// Build address map and extract node IDs
	nodeIDs := make([]string, 0, len(nodeMap))
	for id := range nodeMap {
		nodeIDs = append(nodeIDs, id)
	}

	// Calculate fault tolerance: f = (n-1)/3 for Byzantine fault tolerance
	// For simplicity, we'll use f = (n-1)/3 where n is the number of nodes
	// For 2PC, we typically need f+1 responses (majority)
	n := len(nodeIDs)
	f := (n - 1) / 3
	if f < 0 {
		f = 0
	}

	// Create DistributedDB instance
	db := &DistributedDB{
		p:           props,
		mutex:       sync.Mutex{},
		clusterMap:  clusterMap,
		nodeMap:     nodeMap,
		leaderMap:   leaderMap,
		leaderMutex: sync.RWMutex{},
		shardMap:    make(map[string]string),
		shardMutex:  sync.RWMutex{},
		nodeIDs:     nodeIDs,
		f:           f,
		r:           util.NewRowCodec(props),
		bufPool:     util.NewBufPool(),
	}

	return db, nil
}

// contextKey represents a context key
type contextKey string

const clientIDKey contextKey = "clientID"

// InitThread initializes thread-specific state
func (p *DistributedDB) InitThread(ctx context.Context, threadID int, threadCount int) context.Context {
	// Note: thread related state is passed as part of the context

	// Assign thread ID as client ID
	clientID := string(rune(threadID + 65))
	ctx = context.WithValue(ctx, clientIDKey, clientID)

	return ctx
}

// Close closes all connections and stops all servers
func (p *DistributedDB) Close() error {
	// No-op
	return nil
}

// CleanupThread cleans up thread-specific state
// This is called when a YCSB thread finishes its work.
// We shut down the server here so it can be recreated in the next phase if needed.
func (p *DistributedDB) CleanupThread(cx context.Context) {
	// No-op
}

// Register registers the DistributedDB creator
func Register() {
	ycsb.RegisterDBCreator("distributeddb", &DistributedDBCreator{})
}
