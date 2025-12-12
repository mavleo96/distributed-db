#!/bin/bash

# Script to generate synthetic data and start the client with the generated file
# Usage: ./scripts/benchmark.sh [n] [read_ratio] [intra_shard_ratio] [skew]
#   n: Number of transactions (default: 1000)
#   read_ratio: Read ratio (default: 0.2)
#   intra_shard_ratio: Intra-shard ratio (default: 0.8)
#   skew: Skew parameter for account selection (default: 0.0)

# Parse positional arguments
N=${1:-1000}
READ_RATIO=${2:-0.2}
INTRA_CLUSTER_RATIO=${3:-0.8}
SKEW=${4:-0.0}

# Default values for other data generation parameters
N_NODES=9
N_CLUSTERS=3
ACCOUNT_RANGE_PER_CLUSTER=3000
FILE_NAME="benchmark_${N}_${READ_RATIO}_${INTRA_CLUSTER_RATIO}_${SKEW}.csv"

# Default values for client
WORKERS=10
INIT_BALANCE=10
NUM_ACCOUNTS=9000

# Get the script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Ensure testdata directory exists
mkdir -p "$PROJECT_ROOT/testdata"

# Activate conda environment
if command -v conda &> /dev/null; then
    eval "$(conda shell.bash hook)"
    conda activate cse538
fi

# Generate synthetic data
echo "Generating synthetic data with parameters:"
echo "  N (transactions): $N"
echo "  Read ratio: $READ_RATIO"
echo "  Intra-shard ratio: $INTRA_CLUSTER_RATIO"
echo "  Skew: $SKEW"
echo "  File name: $FILE_NAME"
echo ""

cd "$PROJECT_ROOT"
python3 "$SCRIPT_DIR/create_synth_data.py" \
    --n "$N" \
    --n_nodes "$N_NODES" \
    --n_clusters "$N_CLUSTERS" \
    --account_range_per_cluster "$ACCOUNT_RANGE_PER_CLUSTER" \
    --read_ratio "$READ_RATIO" \
    --intra_cluster_ratio "$INTRA_CLUSTER_RATIO" \
    --skew "$SKEW" \
    --file_name "$FILE_NAME"

if [ $? -ne 0 ]; then
    echo "Error: Failed to generate synthetic data"
    exit 1
fi

# Check if file was created
DATA_FILE="$PROJECT_ROOT/testdata/$FILE_NAME"
if [ ! -f "$DATA_FILE" ]; then
    echo "Error: Generated file not found at $DATA_FILE"
    exit 1
fi

echo "Successfully generated data file: $DATA_FILE"
echo ""

# Start the client
echo "Starting client with parameters:"
echo "  FILE: $DATA_FILE"
echo "  WORKERS: $WORKERS"
echo "  INIT_BALANCE: $INIT_BALANCE"
echo "  NUM_ACCOUNTS: $NUM_ACCOUNTS"
echo ""

cd "$PROJECT_ROOT"
go run cmd/client/main.go \
    --file "$DATA_FILE" \
    --workers "$WORKERS" \
    --init_balance "$INIT_BALANCE" \
    --num_accounts "$NUM_ACCOUNTS"
