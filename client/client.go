package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"distributed-kv-store/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addrFlag := flag.String("addr", "localhost:50051", "Initial node gRPC address to connect to")
	flag.Parse()

	args := flag.Args()
	if len(args) < 2 {
		printUsage()
		os.Exit(1)
	}

	op := strings.ToLower(args[0])
	key := args[1]
	val := ""

	if op == "set" {
		if len(args) < 3 {
			fmt.Println("Error: 'set' operation requires a value.")
			printUsage()
			os.Exit(1)
		}
		val = args[2]
	}

	if op != "get" && op != "set" && op != "delete" {
		fmt.Printf("Error: Unknown operation '%s'\n", op)
		printUsage()
		os.Exit(1)
	}

	result, err := executeOpWithRedirect(*addrFlag, op, key, val)
	if err != nil {
		log.Fatalf("Operation failed: %v", err)
	}

	if op == "get" {
		fmt.Printf("GET %s => %s\n", key, result)
	} else {
		fmt.Printf("%s operation completed successfully.\n", strings.ToUpper(op))
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  client --addr=<node-address> set <key> <value>")
	fmt.Println("  client --addr=<node-address> get <key>")
	fmt.Println("  client --addr=<node-address> delete <key>")
	fmt.Println("\nExamples:")
	fmt.Println("  client --addr=localhost:50051 set username sukhjinder")
	fmt.Println("  client --addr=localhost:50052 get username")
}

func executeOpWithRedirect(addr string, op string, key string, val string) (string, error) {
	currentAddr := addr
	maxRedirects := 5

	for i := 0; i < maxRedirects; i++ {
		log.Printf("[Client] Requesting '%s' for key '%s' from node at %s...", op, key, currentAddr)

		// Set connection dial timeout to avoid blocking indefinitely
		conn, err := grpc.Dial(
			currentAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
			grpc.WithTimeout(500*time.Millisecond),
		)
		if err != nil {
			log.Printf("[Client] Failed to connect to %s. Sleeping and retrying...", currentAddr)
			time.Sleep(200 * time.Millisecond)
			continue
		}

		client := pb.NewKVServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)

		var success bool
		var resultVal string
		var leaderHint string

		switch op {
		case "get":
			res, err := client.Get(ctx, &pb.GetRequest{Key: key})
			cancel()
			_ = conn.Close()
			if err != nil {
				log.Printf("[Client] gRPC network error from %s: %v", currentAddr, err)
				time.Sleep(200 * time.Millisecond)
				continue
			}
			success = res.Success
			resultVal = res.Value
			leaderHint = res.LeaderHint

		case "set":
			res, err := client.Set(ctx, &pb.SetRequest{Key: key, Value: val})
			cancel()
			_ = conn.Close()
			if err != nil {
				log.Printf("[Client] gRPC network error from %s: %v", currentAddr, err)
				time.Sleep(200 * time.Millisecond)
				continue
			}
			success = res.Success
			leaderHint = res.LeaderHint
			resultVal = "OK"

		case "delete":
			res, err := client.Delete(ctx, &pb.DeleteRequest{Key: key})
			cancel()
			_ = conn.Close()
			if err != nil {
				log.Printf("[Client] gRPC network error from %s: %v", currentAddr, err)
				time.Sleep(200 * time.Millisecond)
				continue
			}
			success = res.Success
			leaderHint = res.LeaderHint
			resultVal = "OK"
		}

		// If operation was successful (either key retrieved or update proposed & committed)
		if success {
			return resultVal, nil
		}

		// If the node redirected us to the current leader
		if leaderHint != "" {
			log.Printf("[Client] Follower redirected us to Leader at: %s", leaderHint)
			currentAddr = leaderHint
			continue
		}

		// If the node is a follower but doesn't know who the leader is yet (election in progress)
		log.Printf("[Client] Node at %s is not leader and has no leader hint. Sleeping for election...", currentAddr)
		time.Sleep(250 * time.Millisecond)
	}

	return "", fmt.Errorf("reached maximum redirection/retry limit (%d). Cluster may be split or in election", maxRedirects)
}
