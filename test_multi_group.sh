#!/bin/bash

# Multi-Group Raft Test Script
# This script demonstrates the multi-group functionality

set -e

echo "=== Multi-Group Raft Test ==="

# Build the project
echo "Building project..."
go build -o raft-grpc-example .

# Clean up any existing data
echo "Cleaning up existing data..."
rm -rf /tmp/my-raft-cluster
mkdir -p /tmp/my-raft-cluster/{group1,group2}/{nodeA,nodeB,nodeC}

echo "Starting multi-group cluster..."

# Start nodeA (bootstrap)
echo "Starting nodeA..."
./raft-grpc-example --multi_group --raft_bootstrap \
  --raft_id=nodeA --address=localhost:50051 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=0 &
NODEA_PID=$!

# Start nodeB
echo "Starting nodeB..."
./raft-grpc-example --multi_group \
  --raft_id=nodeB --address=localhost:50052 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=1 &
NODEB_PID=$!

# Start nodeC
echo "Starting nodeC..."
./raft-grpc-example --multi_group \
  --raft_id=nodeC --address=localhost:50053 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=2 &
NODEC_PID=$!

# Function to cleanup on exit
cleanup() {
    echo "Cleaning up processes..."
    kill $NODEA_PID $NODEB_PID $NODEC_PID 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

# Wait for nodes to start
echo "Waiting for nodes to start..."
sleep 5

# Install raftadmin if not available
if ! command -v raftadmin &> /dev/null; then
    echo "Installing raftadmin..."
    go install github.com/Jille/raftadmin/cmd/raftadmin@latest
fi

echo "Configuring Raft clusters..."

# Configure group1 cluster
echo "Configuring group1..."
raftadmin localhost:60051 add_voter nodeB localhost:50052 0
raftadmin --leader multi:///localhost:60051,localhost:60053,localhost:60055 add_voter nodeC localhost:50053 0

# Configure group2 cluster
echo "Configuring group2..."
raftadmin localhost:60052 add_voter nodeB localhost:51052 0
raftadmin --leader multi:///localhost:60052,localhost:60054,localhost:60056 add_voter nodeC localhost:51053 0

echo "Waiting for cluster formation..."
sleep 3

echo "Testing multi-group functionality..."

# Test group1
echo "Testing group1..."
if command -v grpcurl &> /dev/null; then
    grpcurl -plaintext -d '{"word":"supercalifragilisticexpialidocious"}' localhost:50051 Example/AddWord
    grpcurl -plaintext -d '{"word":"antidisestablishmentarianism"}' localhost:50051 Example/AddWord
    echo "Group1 results:"
    grpcurl -plaintext -d '{}' localhost:50051 Example/GetWords
else
    echo "grpcurl not available, skipping manual tests"
fi

# Test group2
echo "Testing group2..."
if command -v grpcurl &> /dev/null; then
    grpcurl -plaintext -d '{"word":"pneumonoultramicroscopicsilicovolcanoconiosiss"}' localhost:51051 Example/AddWord
    grpcurl -plaintext -d '{"word":"hippopotomonstrosesquippedaliophobia"}' localhost:51051 Example/AddWord
    echo "Group2 results:"
    grpcurl -plaintext -d '{}' localhost:51051 Example/GetWords
else
    echo "grpcurl not available, skipping manual tests"
fi

# Test with hammer tool
echo "Testing with hammer tool..."
echo "Testing group1 with hammer..."
timeout 30 go run cmd/hammer/hammer.go --servers=localhost:50051,localhost:50052,localhost:50053 --group_id=group1 || true

echo "Testing group2 with hammer..."
timeout 30 go run cmd/hammer/hammer.go --servers=localhost:51051,localhost:51052,localhost:51053 --group_id=group2 || true

echo "Testing leadership transfer..."
echo "Transferring leadership for group1..."
raftadmin --leader multi:///localhost:60051,localhost:60053,localhost:60055 leadership_transfer || true

echo "Transferring leadership for group2..."
raftadmin --leader multi:///localhost:60052,localhost:60054,localhost:60056 leadership_transfer || true

echo "=== Test completed successfully! ==="
echo "Check the logs above for any errors."
echo "Press Ctrl+C to stop the cluster."

# Keep running until interrupted
wait

