package client

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvv1 "gostore/proto/kv/v1"
)

type Stats struct {
	Uptime    time.Duration
	Keys      int64
	Hits      uint64
	Misses    uint64
	HitRate   float64
	Evictions uint64
}

type Client struct {
	conn *grpc.ClientConn
	rpc  kvv1.KVStoreClient
}

func New(addr string) (*Client, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &Client{
		conn: conn,
		rpc:  kvv1.NewKVStoreClient(conn),
	}, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	_, err := c.rpc.Set(ctx, &kvv1.SetRequest{
		Key:   key,
		Value: val,
		TtlMs: ttl.Milliseconds(),
	})
	return err
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.rpc.Get(ctx, &kvv1.GetRequest{Key: key})
	if err != nil {
		return nil, err
	}
	return resp.GetValue(), nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.rpc.Delete(ctx, &kvv1.DeleteRequest{Key: key})
	return err
}

func (c *Client) Stats(ctx context.Context) (Stats, error) {
	resp, err := c.rpc.Stats(ctx, &kvv1.StatsRequest{})
	if err != nil {
		return Stats{}, err
	}
	return Stats{
		Uptime:    time.Duration(resp.GetUptimeMs()) * time.Millisecond,
		Keys:      int64(resp.GetKeys()),
		Hits:      resp.GetHits(),
		Misses:    resp.GetMisses(),
		HitRate:   resp.GetHitRate(),
		Evictions: resp.GetEvictions(),
	}, nil
}