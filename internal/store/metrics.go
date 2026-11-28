package store

import "time"

type Metrics struct {
	Uptime    time.Duration
	Keys      int
	Hits      uint64
	Misses    uint64
	HitRate   float64
	Evictions uint64
}