package main

import (
	"context"
	"fmt"
	"io"
	"io/ioutil"
	"strings"
	"sync"
	"time"

	"github.com/Jille/raft-grpc-leader-rpc/rafterrors"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Jille/raft-grpc-example/proto"
)

// wordTracker keeps track of the three longest words it ever saw.
type wordTracker struct {
	mtx   sync.RWMutex
	words [3]string
}

var _ raft.FSM = &wordTracker{}

// compareWords returns true if a is longer (lexicography breaking ties).
func compareWords(a, b string) bool {
	if len(a) == len(b) {
		return a < b
	}
	return len(a) > len(b)
}

func cloneWords(words [3]string) []string {
	var ret [3]string
	copy(ret[:], words[:])
	return ret[:]
}

func (f *wordTracker) Apply(l *raft.Log) interface{} {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	w := string(l.Data)
	for i := 0; i < len(f.words); i++ {
		if compareWords(w, f.words[i]) {
			copy(f.words[i+1:], f.words[i:])
			f.words[i] = w
			break
		}
	}
	return nil
}

func (f *wordTracker) Snapshot() (raft.FSMSnapshot, error) {
	// Make sure that any future calls to f.Apply() don't change the snapshot.
	return &snapshot{cloneWords(f.words)}, nil
}

func (f *wordTracker) Restore(r io.ReadCloser) error {
	b, err := ioutil.ReadAll(r)
	if err != nil {
		return err
	}
	words := strings.Split(string(b), "\n")
	copy(f.words[:], words)
	return nil
}

type snapshot struct {
	words []string
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	_, err := sink.Write([]byte(strings.Join(s.words, "\n")))
	if err != nil {
		sink.Cancel()
		return fmt.Errorf("sink.Write(): %v", err)
	}
	return sink.Close()
}

func (s *snapshot) Release() {
}

type rpcInterface struct {
	pb.UnimplementedExampleServer
	wordTracker   *wordTracker
	raft          *raft.Raft
	groupMgr      *GroupManager
	groupInstance *GroupInstance // For single-group servers
}

func (r rpcInterface) AddWord(ctx context.Context, req *pb.AddWordRequest) (*pb.AddWordResponse, error) {
	var instance *GroupInstance
	var err error

	if r.groupInstance != nil {
		// Single-group server mode: use the bound group instance
		instance = r.groupInstance
	} else if req.GetGroupId() != "" {
		// Multi-group manager mode: route by group_id
		instance, err = r.groupMgr.GetGroup(req.GetGroupId())
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "group not found: %v", err)
		}
	} else if r.raft != nil {
		// Legacy single-group mode
		f := r.raft.Apply([]byte(req.GetWord()), time.Second)
		if err := f.Error(); err != nil {
			return nil, rafterrors.MarkRetriable(err)
		}
		return &pb.AddWordResponse{
			CommitIndex: f.Index(),
		}, nil
	} else {
		return nil, status.Error(codes.InvalidArgument, "no valid group or raft instance")
	}

	f := instance.Raft.Apply([]byte(req.GetWord()), time.Second)
	if err := f.Error(); err != nil {
		return nil, rafterrors.MarkRetriable(err)
	}
	return &pb.AddWordResponse{
		CommitIndex: f.Index(),
	}, nil
}

func (r rpcInterface) GetWords(ctx context.Context, req *pb.GetWordsRequest) (*pb.GetWordsResponse, error) {
	var instance *GroupInstance
	var err error

	if r.groupInstance != nil {
		// Single-group server mode: use the bound group instance
		instance = r.groupInstance
	} else if req.GetGroupId() != "" {
		// Multi-group manager mode: route by group_id
		instance, err = r.groupMgr.GetGroup(req.GetGroupId())
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "group not found: %v", err)
		}
	} else if r.wordTracker != nil && r.raft != nil {
		// Legacy single-group mode
		r.wordTracker.mtx.RLock()
		defer r.wordTracker.mtx.RUnlock()
		return &pb.GetWordsResponse{
			BestWords:   cloneWords(r.wordTracker.words),
			ReadAtIndex: r.raft.AppliedIndex(),
		}, nil
	} else {
		return nil, status.Error(codes.InvalidArgument, "no valid group or raft instance")
	}

	instance.WordTracker.mtx.RLock()
	defer instance.WordTracker.mtx.RUnlock()
	return &pb.GetWordsResponse{
		BestWords:   cloneWords(instance.WordTracker.words),
		ReadAtIndex: instance.Raft.AppliedIndex(),
	}, nil
}
