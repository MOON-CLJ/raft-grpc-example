package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/Jille/raft-grpc-leader-rpc/leaderhealth"
	transport "github.com/Jille/raft-grpc-transport"
	"github.com/Jille/raftadmin"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/Jille/raft-grpc-example/proto"
)

var (
	myAddr = flag.String("address", "localhost:50051", "TCP host+port for this node")
	raftId = flag.String("raft_id", "", "Node id used by Raft")

	raftDir       = flag.String("raft_data_dir", "data/", "Raft data dir")
	raftBootstrap = flag.Bool("raft_bootstrap", false, "Whether to bootstrap the Raft cluster")

	enableMultiGroup = flag.Bool("multi_group", false, "Enable multi-group Raft support")
	groupIds         = flag.String("group_ids", "", "Comma-separated list of group IDs to create")
	adminPortBase    = flag.Int("admin_port_base", 0, "Base port for raftadmin (0 to disable separate admin ports)")
	nodeIndex        = flag.Int("node_index", 0, "Node index for admin port calculation")
)

func main() {
	flag.Parse()

	if *raftId == "" {
		log.Fatalf("flag --raft_id is required")
	}

	ctx := context.Background()
	_, port, err := net.SplitHostPort(*myAddr)
	if err != nil {
		log.Fatalf("failed to parse local address (%q): %v", *myAddr, err)
	}
	sock, err := net.Listen("tcp", fmt.Sprintf(":%s", port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer()

	if *enableMultiGroup {
		groupManager := NewGroupManager()

		var groups []string
		if *groupIds != "" {
			groups = strings.Split(*groupIds, ",")
		} else {
			groups = []string{"default"}
		}

		for groupIndex, groupID := range groups {
			_, err := groupManager.CreateGroup(ctx, groupID, *raftId, *myAddr, *raftBootstrap, groupIndex)
			if err != nil {
				log.Fatalf("failed to create Raft group %s: %v", groupID, err)
			}
		}

		// Don't register business service on main server in new architecture
		// Each group will have its own business+transport server

		groupManager.RegisterWithGRPC(s)
		groupManager.StartGroupServers()

		// Start separate admin servers for each group if admin_port_base is specified
		if *adminPortBase > 0 {
			startAdminServers(groups, *nodeIndex, groupManager)
		} else {
			// Fallback: register all groups on main server (original behavior)
			for _, groupID := range groups {
				group, _ := groupManager.GetGroup(groupID)
				raftadmin.Register(s, group.Raft)
			}
		}
	} else {
		wt := &wordTracker{}
		r, tm, err := NewRaft(ctx, *raftId, *myAddr, wt)
		if err != nil {
			log.Fatalf("failed to start raft: %v", err)
		}

		pb.RegisterExampleServer(s, &rpcInterface{
			wordTracker: wt,
			raft:        r,
		})

		tm.Register(s)
		leaderhealth.Setup(r, s, []string{"Example"})
		raftadmin.Register(s, r)
	}

	reflection.Register(s)
	if err := s.Serve(sock); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

// startAdminServers starts separate admin servers for each group
func startAdminServers(groups []string, nodeIndex int, gm *GroupManager) {
	groupCount := len(groups)
	for groupIndex, groupID := range groups {
		adminPort := *adminPortBase + (nodeIndex * groupCount) + groupIndex
		go startAdminServer(groupID, adminPort, gm)
	}
}

// startAdminServer starts a raftadmin server for a specific group
func startAdminServer(groupID string, port int, gm *GroupManager) {
	adminSock, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("failed to listen on admin port %d for group %s: %v", port, groupID, err)
	}

	adminServer := grpc.NewServer()
	group, err := gm.GetGroup(groupID)
	if err != nil {
		log.Fatalf("failed to get group %s: %v", groupID, err)
	}

	raftadmin.Register(adminServer, group.Raft)
	reflection.Register(adminServer)

	// Register health check for this specific group on its admin server
	serviceName := fmt.Sprintf("Example-%s", groupID)
	leaderhealth.Setup(group.Raft, adminServer, []string{serviceName})

	log.Printf("Starting admin server for group %s on port %d", groupID, port)
	if err := adminServer.Serve(adminSock); err != nil {
		log.Fatalf("failed to serve admin for group %s: %v", groupID, err)
	}
}

func NewRaft(ctx context.Context, myID, myAddress string, fsm raft.FSM) (*raft.Raft, *transport.Manager, error) {
	c := raft.DefaultConfig()
	c.LocalID = raft.ServerID(myID)

	baseDir := filepath.Join(*raftDir, myID)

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

	tm := transport.New(raft.ServerAddress(myAddress), []grpc.DialOption{grpc.WithInsecure()})

	r, err := raft.NewRaft(c, fsm, ldb, sdb, fss, tm.Transport())
	if err != nil {
		return nil, nil, fmt.Errorf("raft.NewRaft: %v", err)
	}

	if *raftBootstrap {
		cfg := raft.Configuration{
			Servers: []raft.Server{
				{
					Suffrage: raft.Voter,
					ID:       raft.ServerID(myID),
					Address:  raft.ServerAddress(myAddress),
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
