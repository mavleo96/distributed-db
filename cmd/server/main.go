package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/mavleo96/2pc-mavleo96/internal/appconfig"
	"github.com/mavleo96/2pc-mavleo96/internal/bank"
	"github.com/mavleo96/2pc-mavleo96/internal/database"
	"github.com/mavleo96/2pc-mavleo96/internal/models"
	"github.com/mavleo96/2pc-mavleo96/internal/paxos"
	"github.com/mavleo96/2pc-mavleo96/internal/twopc"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	twopcpb "github.com/mavleo96/2pc-mavleo96/pb/twopc"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
)

func main() {
	log.SetFormatter(&log.TextFormatter{TimestampFormat: "15:04.000"})

	id := flag.String("id", "n1", "Node ID")
	configPath := flag.String("config", "config.yaml", "Path to config file")
	flag.Parse()

	// Load configurations
	// Peer nodes and their addresses, clients, database directory are read from config file
	cfg, err := appconfig.ParseSystemConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	clusterMap, err := appconfig.GetClusterMap(cfg.Nodes)
	if err != nil {
		log.Fatal(err)
	}
	masterNodeMap, err := appconfig.ClusterMapToMasterNodeMap(clusterMap)
	if err != nil {
		log.Fatal(err)
	}

	// Find self node configuration
	selfNode, ok := masterNodeMap[*id]
	if !ok {
		log.Fatal("Node ID not found in config")
	}
	log.Infof("Self node configuration: %s", selfNode.ID)

	// Create context for graceful shutdown (will be cancelled on signal)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverData, err := CreateServer(ctx, selfNode, clusterMap, cfg.DBDir)
	if err != nil {
		log.Fatal(err)
	}
	grpcServer := serverData.grpcServer
	db := serverData.db

	lis, err := net.Listen("tcp", selfNode.Address)
	if err != nil {
		log.Fatal(err)
	}

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	// Start gRPC server in a goroutine
	var wg sync.WaitGroup
	var serveErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Infof("gRPC server listening on %s", selfNode.Address)
		if err := grpcServer.Serve(lis); err != nil {
			serveErr = err
			// Only log the error if it's from closing the listener
			if err.Error() != "use of closed network connection" {
				log.Errorf("gRPC server error: %v", err)
			}
		}
	}()

	// Wait for shutdown signal
	<-sigChan
	log.Info("Received shutdown signal, shutting down gracefully...")

	// Cancel context to stop paxos server
	cancel()

	// Stop gRPC server gracefully (waits for existing RPCs to complete)
	// This stops accepting new connections and waits for existing RPCs to finish
	log.Info("Stopping gRPC server...")
	grpcServer.GracefulStop()
	log.Info("gRPC server stopped")

	// Close all node connections
	log.Info("Closing node connections...")
	for _, node := range masterNodeMap {
		if err := node.Close(); err != nil {
			log.Warnf("Error closing node connection %s: %v", node.ID, err)
		}
	}

	// Close database
	if db != nil {
		log.Info("Closing database...")
		if err := db.Close(); err != nil {
			log.Warnf("Error closing database: %v", err)
		}
	}

	// Wait for gRPC server to finish
	wg.Wait()

	if serveErr != nil && serveErr.Error() != "use of closed network connection" {
		log.Fatalf("gRPC server error: %v", serveErr)
	}

	log.Info("Server shut down complete")
}

// ServerData represents the data needed to create a server
type ServerData struct {
	grpcServer *grpc.Server
	db         *database.Database
	bankNode   *bank.BankServer
	paxosNode  *paxos.PaxosServer
	twopcNode  *twopc.TwoPCServer
}

// CreateServer creates a server with the given data
func CreateServer(ctx context.Context, selfNode *models.Node, clusterMap models.ClusterNodeMap, dbDir string) (*ServerData, error) {

	dbPath := filepath.Join(dbDir, selfNode.ID+".db")
	walPath := filepath.Join(dbDir, selfNode.ID+"wal.log")
	log.Infof("Initializing database at %s", dbPath)
	db, err := database.CreateDatabase(dbPath, walPath)
	if err != nil {
		return nil, err
	}

	grpcServer := grpc.NewServer()

	node := bank.NewBankServer(selfNode, clusterMap, db)
	log.Infof("[Main] Created bank server with address: %s", selfNode.Address)
	bankpb.RegisterBankNodeServer(grpcServer, node)
	paxospb.RegisterPaxosNodeServer(grpcServer, node.PaxosServer)
	twopcpb.RegisterTwoPCNodeServer(grpcServer, node.TwoPCServer)

	// Start server (it will stop when ctx is cancelled)
	go node.Start(ctx)

	return &ServerData{
		grpcServer: grpcServer,
		db:         db,
		bankNode:   node,
		paxosNode:  node.PaxosServer,
		twopcNode:  node.TwoPCServer,
	}, nil
}
