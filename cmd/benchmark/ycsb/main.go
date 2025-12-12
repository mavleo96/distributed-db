package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"github.com/magiconair/properties"
	"github.com/mavleo96/2pc-mavleo96/benchmark/client/distributeddb"
	"github.com/pingcap/go-ycsb/pkg/client"
	"github.com/pingcap/go-ycsb/pkg/measurement"
	"github.com/pingcap/go-ycsb/pkg/prop"
	_ "github.com/pingcap/go-ycsb/pkg/workload"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

func main() {
	// Command-line flags
	readProportion := flag.Float64("read", 0.1, "Read proportion (0-1)")
	updateProportion := flag.Float64("update", 0.9, "Update proportion (0-1)")
	skew := flag.Float64("skew", 0.0, "Distribution skew (0=uniform, 1=zipfian)")
	recordCount := flag.Int("records", 500, "Number of records")
	operationCount := flag.Int("operations", 1000, "Number of operations")
	threadCount := flag.Int("threads", 10, "Number of threads")
	flag.Parse()

	// Validate proportions
	if *readProportion < 0 || *readProportion > 1 {
		log.Fatal("read proportion must be between 0 and 1")
	}
	if *updateProportion < 0 || *updateProportion > 1 {
		log.Fatal("update proportion must be between 0 and 1")
	}
	if *skew < 0 || *skew > 1 {
		log.Fatal("skew must be between 0 and 1")
	}
	totalProportion := *readProportion + *updateProportion
	if totalProportion > 1 {
		log.Fatalf("read + update proportions (%.2f) cannot exceed 1.0", totalProportion)
	}
	// Calculate delete proportion to make total = 1.0
	deleteProportion := 1.0 - totalProportion

	// Register DistributedDB database
	distributeddb.Register()

	// Create properties
	props := properties.NewProperties()
	props.Set(prop.RecordCount, fmt.Sprintf("%d", *recordCount))
	props.Set(prop.OperationCount, fmt.Sprintf("%d", *operationCount))
	props.Set(prop.ThreadCount, fmt.Sprintf("%d", *threadCount))

	// Set distribution based on skew
	if *skew == 0.0 {
		props.Set(prop.RequestDistribution, "uniform")
	} else {
		props.Set(prop.RequestDistribution, "zipfian")
		// YCSB uses hotspotdatafraction for zipfian, approximate with skew
		props.Set("hotspotdatafraction", fmt.Sprintf("%.2f", *skew))
	}

	props.Set(prop.Workload, "core")
	props.Set("readproportion", fmt.Sprintf("%.2f", *readProportion))
	props.Set("updateproportion", fmt.Sprintf("%.2f", *updateProportion))
	props.Set("scanproportion", "0.0") // Always zero as requested
	props.Set("deleteproportion", fmt.Sprintf("%.2f", deleteProportion))

	// Initialize measurement
	measurement.InitMeasure(props)

	// Create workload
	workloadName := props.GetString(prop.Workload, "core")
	workloadCreator := ycsb.GetWorkloadCreator(workloadName)
	if workloadCreator == nil {
		log.Fatalf("workload creator %s not found", workloadName)
	}
	workload, err := workloadCreator.Create(props)
	if err != nil {
		log.Fatalf("create workload failed: %v", err)
	}
	defer workload.Close()

	// Create database
	dbCreator := ycsb.GetDBCreator("distributeddb")
	if dbCreator == nil {
		log.Fatal("database creator 'distributeddb' not found")
	}

	db, err := dbCreator.Create(props)
	if err != nil {
		log.Fatalf("create database failed: %v", err)
	}
	defer db.Close()

	// Wrap database with client wrapper
	wrappedDB := client.DbWrapper{DB: db}

	ctx := context.Background()

	// Load phase
	log.Println("Starting load phase...")
	loadProps := properties.NewProperties()
	// Copy all properties from props
	for k, v := range props.Map() {
		loadProps.Set(k, v)
	}
	loadProps.Set(prop.DoTransactions, "false")
	loadProps.Set(prop.Command, "load")
	loadClient := client.NewClient(loadProps, workload, wrappedDB)
	loadClient.Run(ctx)
	log.Println("Load complete.")

	// Run phase
	log.Println("Running benchmark...")
	runProps := properties.NewProperties()
	// Copy all properties from props
	for k, v := range props.Map() {
		runProps.Set(k, v)
	}
	runProps.Set(prop.DoTransactions, "true")
	runProps.Set(prop.Command, "run")
	runClient := client.NewClient(runProps, workload, wrappedDB)
	runClient.Run(ctx)

	// Output measurements
	log.Println("Benchmark complete.")
	measurement.Output()
}
