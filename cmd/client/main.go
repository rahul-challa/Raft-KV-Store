package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	var serversFlag string
	flag.StringVar(&serversFlag, "servers", "localhost:8000,localhost:8001,localhost:8002",
		"Comma-separated list of KV server addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "Give up after this long without a leader (0 retries forever)")
	flag.Parse()

	if flag.NArg() < 2 {
		fmt.Fprintln(os.Stderr, "usage: client [flags] <get|put|delete> <key> [value]")
		os.Exit(1)
	}

	addrs := strings.Split(serversFlag, ",")
	clients := make([]kvpb.KVServiceClient, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("dial %s: %v", addr, err)
		}
		defer conn.Close()
		clients[i] = kvpb.NewKVServiceClient(conn)
	}

	c := kvserver.NewClient(clients)
	c.Timeout = *timeout
	cmd := strings.ToLower(flag.Arg(0))
	key := flag.Arg(1)

	switch cmd {
	case "get":
		value, found, err := c.Get(key)
		if err != nil {
			log.Fatalf("get: %v", err)
		}
		if !found {
			fmt.Printf("(not found)\n")
		} else {
			fmt.Println(value)
		}

	case "put":
		if flag.NArg() < 3 {
			log.Fatal("put requires a value argument")
		}
		if err := c.Put(key, flag.Arg(2)); err != nil {
			log.Fatalf("put: %v", err)
		}
		fmt.Println("OK")

	case "delete":
		if err := c.Delete(key); err != nil {
			log.Fatalf("delete: %v", err)
		}
		fmt.Println("OK")

	default:
		log.Fatalf("unknown command %q (valid: get, put, delete)", cmd)
	}
}
