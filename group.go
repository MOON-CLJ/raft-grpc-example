package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/Jille/raft-grpc-leader-rpc/leaderhealth"
	transport "github.com/Jille/raft-grpc-transport"
	"github.com/Jille/raftadmin"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/Jille/raft-grpc-example/proto"
)

type GroupManager struct {
	mu     sync.RWMutex
	groups map[string]*GroupInstance
}

type GroupInstance struct {
	GroupID       string
	Raft          *raft.Raft
	Transport     *transport.Manager
	WordTracker   *wordTracker
	TransportAddr string // Store the transport address
}

func NewGroupManager() *GroupManager {
	return &GroupManager{
		groups: make(map[string]*GroupInstance),
	}
}

func (gm *GroupManager) CreateGroup(ctx context.Context, groupID, nodeID, baseAddress string, bootstrap bool, groupIndex int) (*GroupInstance, error) {
	gm.mu.Lock()
	defer gm.mu.Unlock()

	if _, exists := gm.groups[groupID]; exists {
		return nil, fmt.Errorf("group %s already exists", groupID)
	}

	wt := &wordTracker{}

	// Calculate unique address for this group by adding group index to port
	host, port, err := net.SplitHostPort(baseAddress)
	if err != nil {
		return nil, fmt.Errorf("invalid address %s: %v", baseAddress, err)
	}

	portNum, err := strconv.Atoi(port)
	if err != nil {
		return nil, fmt.Errorf("invalid port %s: %v", port, err)
	}

	// Each group gets a unique port: base_port + group_index * 1000
	groupAddress := fmt.Sprintf("%s:%d", host, portNum + groupIndex * 1000)

	r, tm, err := NewRaftWithGroupID(ctx, groupID, nodeID, groupAddress, wt, bootstrap)
	if err != nil {
		return nil, fmt.Errorf("failed to create Raft for group %s: %v", groupID, err)
	}

	instance := &GroupInstance{
		GroupID:       groupID,
		Raft:          r,
		Transport:     tm,
		WordTracker:   wt,
		TransportAddr: groupAddress,
	}

	gm.groups[groupID] = instance
	log.Printf("Created Raft group: %s (node: %s, address: %s)", groupID, nodeID, groupAddress)
	return instance, nil
}

func (gm *GroupManager) GetGroup(groupID string) (*GroupInstance, error) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	group, exists := gm.groups[groupID]
	if !exists {
		return nil, fmt.Errorf("group %s not found", groupID)
	}
	return group, nil
}

func (gm *GroupManager) RegisterWithGRPC(s *grpc.Server) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	// In the new architecture, we don't register anything on the main server
	// Each group will have its own business+transport server
}

func (gm *GroupManager) StartGroupServers() {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	for _, group := range gm.groups {
		go gm.startGroupServer(group)
	}
}

func (gm *GroupManager) startGroupServer(group *GroupInstance) {
	sock, err := net.Listen("tcp", group.TransportAddr)
	if err != nil {
		log.Fatalf("failed to listen on address %s for group %s: %v", group.TransportAddr, group.GroupID, err)
	}

	groupServer := grpc.NewServer()

	// Register business service for this specific group
	pb.RegisterExampleServer(groupServer, &rpcInterface{
		groupInstance: group,
	})

	// Register transport
	group.Transport.Register(groupServer)

	// Register admin service for this specific group
	raftadmin.Register(groupServer, group.Raft)

	// Register health check for this specific group
	serviceName := fmt.Sprintf("Example-%s", group.GroupID)
	leaderhealth.Setup(group.Raft, groupServer, []string{serviceName})

	// Register reflection
	reflection.Register(groupServer)

	log.Printf("Starting group server for %s on %s", group.GroupID, group.TransportAddr)
	if err := groupServer.Serve(sock); err != nil {
		log.Fatalf("failed to serve group %s: %v", group.GroupID, err)
	}
}

func NewRaftWithGroupID(ctx context.Context, groupID, nodeID, address string, fsm raft.FSM, bootstrap bool) (*raft.Raft, *transport.Manager, error) {
	c := raft.DefaultConfig()
	c.LocalID = raft.ServerID(nodeID)

	baseDir := filepath.Join(*raftDir, groupID, nodeID)

	ldb, err := boltdb.NewBoltStore(filepath.Join(baseDir, "logs.dat"))
	if err != nil {
		return nil, nil, fmt.Errorf(`boltdb.NewBoltStore(%q): %v`, filepath.Join(baseDir, "logs.dat"), err)
	}

	sdb, err := boltdb.NewBoltStore(filepath.Join(baseDir, "stable.dat"))
	if err != nil {
		return nil, nil, fmt.Errorf(`boltdb.NewBoltStore(%q): %v`, filepath.Join(baseDir, "stable.dat"), err)
	}

	fss, err := raft.NewFileSnapshotStore(baseDir, 3, os.Stderr)
	if err != nil {
		return nil, nil, fmt.Errorf(`raft.NewFileSnapshotStore(%q, ...): %v`, baseDir, err)
	}

	tm := transport.New(raft.ServerAddress(address), []grpc.DialOption{grpc.WithInsecure()})

	r, err := raft.NewRaft(c, fsm, ldb, sdb, fss, tm.Transport())
	if err != nil {
		return nil, nil, fmt.Errorf("raft.NewRaft: %v", err)
	}

	if bootstrap {
		cfg := raft.Configuration{
			Servers: []raft.Server{
				{
					Suffrage: raft.Voter,
					ID:       raft.ServerID(nodeID),
					Address:  raft.ServerAddress(address),
				},
			},
		}
		f := r.BootstrapCluster(cfg)
		if err := f.Error(); err != nil {
			return nil, nil, fmt.Errorf("raft.Raft.BootstrapCluster: %v", err)
		}
	}

	return r, tm, nil
}

