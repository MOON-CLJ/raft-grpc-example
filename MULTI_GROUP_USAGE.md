# Multi-Group Raft Usage Guide

## Overview

This enhanced version supports multiple Raft groups within a single process. Each group has its own complete service (business + transport + health) on dedicated ports, ensuring complete isolation and proper leader-based routing.

## Port Architecture

### Group Service Ports (Business + Raft Transport)
Each group has its own complete service on dedicated ports:

**group1 servers:**
- nodeA: `50051` (base_port + 0*1000)
- nodeB: `50052` (base_port + 0*1000)
- nodeC: `50053` (base_port + 0*1000)

**group2 servers:**
- nodeA: `51051` (base_port + 1*1000)
- nodeB: `51052` (base_port + 1*1000)
- nodeC: `51053` (base_port + 1*1000)

Each group server includes:
- Example gRPC service (business logic)
- RaftTransport service (Raft communication)
- Health check service (leader detection)
- Reflection service (for grpcurl)

### Admin Ports (RaftAdmin Management)
For 2 groups (group1, group2) and 3 nodes:

**nodeA (node_index=0):**
- group1 admin: `60051` (60051 + 0*2 + 0)
- group2 admin: `60052` (60051 + 0*2 + 1)

**nodeB (node_index=1):**
- group1 admin: `60053` (60051 + 1*2 + 0)
- group2 admin: `60054` (60051 + 1*2 + 1)

**nodeC (node_index=2):**
- group1 admin: `60055` (60051 + 2*2 + 0)
- group2 admin: `60056` (60051 + 2*2 + 1)

## Usage Examples

### 1. Start Multi-Group Cluster

```bash
# Terminal 1 - nodeA
$ mkdir -p /tmp/my-raft-cluster/{group1,group2}/{nodeA,nodeB,nodeC}
$ ./raft-grpc-example --multi_group --raft_bootstrap \
  --raft_id=nodeA --address=localhost:50051 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=0

# Terminal 2 - nodeB
$ ./raft-grpc-example --multi_group \
  --raft_id=nodeB --address=localhost:50052 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=1

# Terminal 3 - nodeC
$ ./raft-grpc-example --multi_group \
  --raft_id=nodeC --address=localhost:50053 \
  --raft_data_dir=/tmp/my-raft-cluster \
  --group_ids=group1,group2 \
  --admin_port_base=60051 --node_index=2
```

### 2. Configure Raft Clusters

```bash
# Terminal 4 - Install raftadmin if not already installed
$ go install github.com/Jille/raftadmin/cmd/raftadmin@latest

# Configure group1 cluster (admin ports: 60051, 60053, 60055)
# Note: Use the transport addresses for Raft communication
$ raftadmin localhost:60051 add_voter nodeB localhost:50052 0
$ raftadmin --leader multi:///localhost:60051,localhost:60053,localhost:60055 add_voter nodeC localhost:50053 0

# Configure group2 cluster (admin ports: 60052, 60054, 60056)
# Note: Use the transport addresses for Raft communication (group2 uses ports 51051-51053)
$ raftadmin localhost:60052 add_voter nodeB localhost:51052 0
$ raftadmin --leader multi:///localhost:60052,localhost:60054,localhost:60056 add_voter nodeC localhost:51053 0
```

### 3. Test Multi-Group Functionality

```bash
# Test group1 business functionality (connect to group1 server)
$ grpcurl -plaintext -d '{"word":"supercalifragilisticexpialidocious"}' localhost:50051 Example/AddWord
$ grpcurl -plaintext -d '{"word":"antidisestablishmentarianism"}' localhost:50051 Example/AddWord

# Test group2 business functionality (connect to group2 server)
$ grpcurl -plaintext -d '{"word":"pneumonoultramicroscopicsilicovolcanoconiosiss"}' localhost:51051 Example/AddWord
$ grpcurl -plaintext -d '{"word":"hippopotomonstrosesquippedaliophobia"}' localhost:51051 Example/AddWord

# Query results from different groups
$ grpcurl -plaintext -d '{}' localhost:50051 Example/GetWords   # group1 data
$ grpcurl -plaintext -d '{}' localhost:51051 Example/GetWords   # group2 data

# Test health checks for each group (on group servers)
$ grpcurl -plaintext -d '{"service":"Example-group1"}' localhost:50051 grpc.health.v1.Health/Check
$ grpcurl -plaintext -d '{"service":"Example-group2"}' localhost:51051 grpc.health.v1.Health/Check

# Test admin functionality
$ raftadmin localhost:60051 get_configuration  # group1 configuration
$ raftadmin localhost:60052 get_configuration  # group2 configuration
```

### 4. Load Testing with Enhanced Hammer Tool

```bash
# Test group1 with hammer tool
$ go run cmd/hammer/hammer.go --servers=localhost:50051,localhost:50052,localhost:50053 --group_id=group1 &

# Test group2 with hammer tool
$ go run cmd/hammer/hammer.go --servers=localhost:51051,localhost:51052,localhost:51053 --group_id=group2 &

# Wait for both tests to complete
$ wait

# Test single node (only if you know it's the leader)
$ go run cmd/hammer/hammer.go --servers=localhost:50053 --group_id=group1  # nodeC is leader
$ go run cmd/hammer/hammer.go --servers=localhost:51051 --group_id=group2  # check leader first

# Test single-group mode (backward compatibility)
$ go run cmd/hammer/hammer.go --servers=localhost:50051,localhost:50052,localhost:50053
```

### 5. Leadership Transfer (Per Group)

```bash
# Transfer leadership for group1
$ raftadmin --leader multi:///localhost:60051,localhost:60053,localhost:60055 leadership_transfer

# Transfer leadership for group2
$ raftadmin --leader multi:///localhost:60052,localhost:60054,localhost:60056 leadership_transfer
```

## Backward Compatibility

### Single Group Mode (Original Behavior)
```bash
# Without --multi_group flag, works as before
$ ./raft-grpc-example --raft_bootstrap --raft_id=nodeA --address=localhost:50051 --raft_data_dir=/tmp/my-raft-cluster
```

### Multi-Group Without Separate Admin Ports
```bash
# Use --admin_port_base=0 to disable separate admin ports (not recommended)
$ ./raft-grpc-example --multi_group --group_ids=group1,group2 --admin_port_base=0
```

## Key Features

1. **Complete Isolation**: Each group has its own business+transport server with dedicated ports
2. **Leader-Based Routing**: Clients automatically connect to the leader node using health checks
3. **Independent State**: Each group maintains completely separate word tracking state
4. **Scalable**: Easy to add more groups or nodes
5. **Backward Compatible**: Single group mode still works as before

## Troubleshooting

### Port Conflicts
If you encounter port conflicts, adjust the `--admin_port_base` value:
```bash
--admin_port_base=70051  # Use different base port
```

### Group Not Found Errors
Ensure all nodes in the cluster use the same `--group_ids` parameter:
```bash
--group_ids=group1,group2  # Must be identical across all nodes
```

### Admin Connection Issues
Verify the correct admin port calculation:
```
admin_port = admin_port_base + (node_index * group_count) + group_index
```

### Health Check Failures with Hammer Tool
If you see `status=NOT_SERVING` errors or hammer tool hangs, check these issues:

**1. Missing group_id parameter:**
```bash
# ❌ Wrong - missing group_id
$ go run cmd/hammer/hammer.go --servers=localhost:50051

# ✅ Correct - with group_id
$ go run cmd/hammer/hammer.go --servers=localhost:50051 --group_id=group1
```

**2. Connecting to Follower nodes only:**
```bash
# ❌ Wrong - only connecting to one node (might be Follower)
$ go run cmd/hammer/hammer.go --servers=localhost:50051 --group_id=group1

# ✅ Correct - connect to all nodes (auto-discovers Leader)
$ go run cmd/hammer/hammer.go --servers=localhost:50051,localhost:50052,localhost:50053 --group_id=group1
```

The health check service names are:
- group1: `Example-group1`
- group2: `Example-group2`
- single-group mode: `Example`

**Note**: Always connect to all nodes in the cluster to ensure proper Leader discovery and fast performance.

