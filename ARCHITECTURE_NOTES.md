# Multi-Group Raft Architecture Notes

## Directory Structure
Ensure the correct directory structure is created before starting:
```bash
mkdir -p /tmp/my-raft-cluster/{group1,group2}/{nodeA,nodeB,nodeC}
```

## Transport Port Allocation
Each Raft group gets its own transport port to avoid conflicts:
- Group 0: base_port + 0*1000
- Group 1: base_port + 1*1000
- Group N: base_port + N*1000

## Service Architecture
1. **Group Servers**: Each group has its own complete server (business + transport + health)
2. **Admin Services**: Each group has its own admin server for management + health checks

This architecture ensures complete isolation between Raft groups and follows raft-grpc-leader-rpc design principles.

### Health Check Architecture
- **Group Servers**: Each group server has health checks tied to its Raft leader status
- **Admin Servers**: Each admin server has health checks for its specific group
- **Leader Routing**: Clients automatically connect to the leader using health checks

This ensures proper leader-based routing as designed by raft-grpc-leader-rpc library.

## Fixed Issues
- ✅ **Duplicate Service Registration**: Fixed by giving each group its own transport server
- ✅ **Directory Creation**: Fixed by updating documentation and test scripts
- ✅ **Port Conflicts**: Fixed by using different ports for each group's transport
- ✅ **Health Check Conflicts**: Fixed by registering health checks only once
- ✅ **Hammer Tool Health Check Bug**: Fixed health check service name mismatch
  - Problem: Hammer tool requested `Example` but servers registered `Example-group1`, `Example-group2`
  - Solution: Added `--group_id` parameter to dynamically set health check service name

