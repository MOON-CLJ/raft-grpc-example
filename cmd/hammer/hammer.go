// Binary hammer sends requests to your Raft cluster as fast as it can.
// It sends the written out version of the Dutch numbers up to 2000.
// In the end it asks the Raft cluster what the longest three words were.
// Works with both single-group and multi-group architectures.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	_ "github.com/Jille/grpc-multi-resolver"
	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"google.golang.org/grpc"
	_ "google.golang.org/grpc/health"
	ntw "moul.io/number-to-words"

	pb "github.com/Jille/raft-grpc-example/proto"
)

var (
	servers   = flag.String("servers", "localhost:50051,localhost:50052,localhost:50053", "Comma-separated list of server addresses")
	groupID   = flag.String("group_id", "", "Group ID for health check (e.g., group1, group2). If empty, uses 'Example'")
)

func main() {
	flag.Parse()

	// Determine health check service name
	healthServiceName := "Example"
	if *groupID != "" {
		healthServiceName = fmt.Sprintf("Example-%s", *groupID)
	}

	serviceConfig := fmt.Sprintf(`{"healthCheckConfig": {"serviceName": "%s"}, "loadBalancingConfig": [ { "round_robin": {} } ]}`, healthServiceName)
	retryOpts := []grpc_retry.CallOption{
		grpc_retry.WithBackoff(grpc_retry.BackoffExponential(100 * time.Millisecond)),
		grpc_retry.WithMax(5),
	}

	target := fmt.Sprintf("multi:///%s", *servers)
	conn, err := grpc.Dial(target,
		grpc.WithDefaultServiceConfig(serviceConfig), grpc.WithInsecure(),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
		grpc.WithUnaryInterceptor(grpc_retry.UnaryClientInterceptor(retryOpts...)))
	if err != nil {
		log.Fatalf("dialing failed: %v", err)
	}
	defer conn.Close()
	c := pb.NewExampleClient(conn)

	log.Printf("Testing servers: %s", *servers)

	ch := generateWords()

	var wg sync.WaitGroup
	for i := 0; 10 > i; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for w := range ch {
				_, err := c.AddWord(context.Background(), &pb.AddWordRequest{
					Word: w,
				})
				if err != nil {
					log.Fatalf("AddWord RPC failed: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	resp, err := c.GetWords(context.Background(), &pb.GetWordsRequest{})
	if err != nil {
		log.Fatalf("GetWords RPC failed: %v", err)
	}
	fmt.Printf("Results: %v\n", resp)
}

func generateWords() <-chan string {
	ch := make(chan string, 1)
	go func() {
		for i := 1; 2000 > i; i++ {
			ch <- ntw.IntegerToNlNl(i)
		}
		close(ch)
	}()
	return ch
}
