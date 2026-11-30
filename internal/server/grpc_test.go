package server_test

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"gostore/internal/server"
	"gostore/internal/store"
	kvv1 "gostore/proto/kv/v1"
)

func startTestServer(t *testing.T) kvv1.KVStoreClient {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0") // Random port
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	kvv1.RegisterKVStoreServer(grpcServer, server.NewGRPCServer(store.NewMemoryStore(store.Config{})))

	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.GracefulStop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return kvv1.NewKVStoreClient(conn)
}

func TestGRPCServer_CRUD(t *testing.T) {
	client := startTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := client.Set(ctx, &kvv1.SetRequest{
		Key:   "boss",
		Value: []byte("malenia"),
		TtlMs: 500000,
		
	})
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	resp, err := client.Get(ctx, &kvv1.GetRequest{Key: "boss"})
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if !bytes.Equal(resp.GetValue(), []byte("malenia")) {
		t.Errorf("got %q, want %q", resp.GetValue(), "malenia")
	}

	if _, err := client.Delete(ctx, &kvv1.DeleteRequest{Key: "boss"}); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	_, err = client.Get(ctx, &kvv1.GetRequest{Key: "boss"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("got status %v, want NotFound", status.Code(err))
	}
}