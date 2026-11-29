package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"gostore/internal/store"
	kvv1 "gostore/proto/kv/v1"
)

type GRPCServer struct {
	kvv1.UnimplementedKVStoreServer
	store store.Store
}

func NewGRPCServer(s store.Store) *GRPCServer {
	return &GRPCServer{
		store: s,
	}
} 

func (s *GRPCServer) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	val, err := s.store.Get(req.GetKey())
	if err != nil {
		return nil, MapError(err)
	}
	return &kvv1.GetResponse{Value: val}, nil
}

func (s *GRPCServer) Set(ctx context.Context, req *kvv1.SetRequest) (*kvv1.SetResponse, error) {
	ttl := time.Duration(req.GetTtlMs()) * time.Millisecond
	if err := s.store.Set(req.GetKey(), req.GetValue(), ttl); err != nil {
		return nil, MapError(err)
	}
	return &kvv1.SetResponse{}, nil
}

func (s *GRPCServer) Delete(ctx context.Context, req *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	if err := s.store.Delete(req.GetKey()); err != nil {
		return nil, MapError(err)
	}
	return &kvv1.DeleteResponse{}, nil
}

func (s *GRPCServer) Stats(ctx context.Context, req *kvv1.StatsRequest) (*kvv1.StatsResponse, error) {
	metrics := s.store.Stats()
	return &kvv1.StatsResponse{
		UptimeMs: metrics.Uptime.Milliseconds(),
		Keys: int64(metrics.Keys),
		Hits: metrics.Hits,
		Misses: metrics.Misses, 
		HitRate: metrics.HitRate,
		Evictions: metrics.Evictions}, nil
}

func MapError(err error) error {
	switch {
		case errors.Is(err, store.ErrKeyDoesNotExist):
			return status.Error(codes.NotFound, err.Error())
		case errors.Is(err, store.ErrEmptyKey):
			return status.Error(codes.InvalidArgument, err.Error())
		default:
			return status.Error(codes.Internal, err.Error())
	}
}