package store

import "time"

const (
	NoExpiration time.Duration = 0
	Unbounded    int           = 0
)

type Store interface {
	Get(key string) ([]byte, error)
	Set(key string, value []byte, ttl time.Duration) error
	Delete(key string) error
	Close()
	Stats() Metrics
}

type Config struct {
	ShardCount    int
	MaxKeys       int
	SweepInterval time.Duration
}