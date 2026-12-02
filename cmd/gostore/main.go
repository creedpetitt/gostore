package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"gostore/internal/server"
	"gostore/internal/store"
	"gostore/pkg/client"
	kvv1 "gostore/proto/kv/v1"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	if os.Args[1] == "serve" {
		runServe(os.Args[2:])
		return
	}

	runClient(os.Args[1:])
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", ":50051", "gRPC listen address")
	shards := fs.Int("shards", 32, "number of lock shards")
	maxKeys := fs.Int("max-keys", 0, "max keys per shard (0 = unlimited)")
	sweepInterval := fs.Duration("sweep-interval", 1*time.Second, "TTL sweep interval (0 = disabled)")
	walDir := fs.String("wal", "", "directory for write-ahead log (empty disables WAL)")
	_ = fs.Parse(args)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	var kv store.Store = store.NewMemoryStore(store.Config{
		ShardCount:    *shards,
		MaxKeys:       *maxKeys,
		SweepInterval: *sweepInterval,
	})

	if *walDir != "" {
		kv, err = store.NewWALStore(kv, *walDir)
		if err != nil {
			log.Fatalf("failed to init WAL: %v", err)
		}
	}
	defer kv.Close()

	grpcServer := grpc.NewServer()
	kvv1.RegisterKVStoreServer(grpcServer, server.NewGRPCServer(kv))
	reflection.Register(grpcServer)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("gostore listening on %s", *addr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	grpcServer.GracefulStop()
}

func runClient(args []string) {
	defaultAddr := os.Getenv("GOSTORE_ADDR")
	if defaultAddr == "" {
		defaultAddr = "localhost:50051"
	}

	fs := flag.NewFlagSet("gostore", flag.ExitOnError)
	addr := fs.String("addr", defaultAddr, "gostore server address")
	_ = fs.Parse(args)

	pos := fs.Args()
	if len(pos) < 1 {
		printUsage()
		os.Exit(1)
	}

	c, err := client.New(*addr)
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	switch pos[0] {
	case "stats":
		s, err := c.Stats(ctx)
		if err != nil {
			log.Fatalf("stats failed: %v", err)
		}
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "METRIC\tVALUE")
		fmt.Fprintln(w, "------\t-----")
		fmt.Fprintf(w, "Uptime\t%s\n", s.Uptime.Round(time.Second))
		fmt.Fprintf(w, "Keys\t%d\n", s.Keys)
		fmt.Fprintf(w, "Hits\t%d\n", s.Hits)
		fmt.Fprintf(w, "Misses\t%d\n", s.Misses)
		fmt.Fprintf(w, "Hit Rate\t%.1f%%\n", s.HitRate)
		fmt.Fprintf(w, "Evictions\t%d\n", s.Evictions)
		w.Flush()

	case "get":
		if len(pos) < 2 {
			log.Fatalf("usage: gostore get <key>")
		}
		val, err := c.Get(ctx, pos[1])
		if err != nil {
			log.Fatalf("get failed: %v", err)
		}
		fmt.Println(string(val))

	case "set":
		if len(pos) < 3 {
			log.Fatalf("usage: gostore set <key> <value> [ttl, e.g. 30s]")
		}
		var ttl time.Duration
		if len(pos) >= 4 {
			ttl, err = time.ParseDuration(pos[3])
			if err != nil {
				log.Fatalf("invalid ttl %q: %v", pos[3], err)
			}
		}
		if err := c.Set(ctx, pos[1], []byte(pos[2]), ttl); err != nil {
			log.Fatalf("set failed: %v", err)
		}
		fmt.Println("OK")

	case "del":
		if len(pos) < 2 {
			log.Fatalf("usage: gostore del <key>")
		}
		if err := c.Delete(ctx, pos[1]); err != nil {
			log.Fatalf("del failed: %v", err)
		}
		fmt.Println("OK")

	default:
		log.Fatalf("unknown command %q (use serve, get, set, del, or stats)", pos[0])
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  gostore serve [-addr :50051] [-wal ./data] [-shards 32] [-max-keys 0]")
	fmt.Fprintln(os.Stderr, "  gostore [-addr host:port] <get|set|del|stats> [args...]")
}