package store

import "time"

type Store interface {
	Get(key string) ([]byte, error)
	Set(key string, value []byte, ttl time.Duration) error
	Delete (key string) error
}

type Config struct {
	ShardCount			int 
	MaxKeys				int
	EvictionInterval	time.Duration	
}