package store

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type Shard struct {
	mu   sync.Mutex
	data map[string]MemoryEntry
	lru  *lru
	_    [40]byte // Pad to 64 byte CPU cache line to prevent false sharing
}

type MemoryEntry struct {
	value     []byte
	expiresAt time.Time
}

type MemoryStore struct {
	shards 		[]*Shard
	config 		Config
	done		chan struct{}
	wg      	sync.WaitGroup
	closeOnce	sync.Once 	
	
	startedAt time.Time
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
}

func NewMemoryStore(cfg Config) *MemoryStore {
	shardCount := cfg.ShardCount
	if shardCount <= 0 {
		shardCount = 32
	}

	shards := make([]*Shard, shardCount)
	for i := range shards {
		s := &Shard{
			data: make(map[string]MemoryEntry),
		}
		if cfg.MaxKeys > 0 {
			s.lru = newLRU(cfg.MaxKeys)
		}
		shards[i] = s
	}

	ms := &MemoryStore{
		shards: shards,
		config: cfg,
		startedAt: time.Now(),
		done: make(chan struct{}),
	}

	if cfg.SweepInterval > 0 {
		ms.wg.Add(1)
		go ms.SweepLoop()
	}

	return ms
}

func (ms *MemoryStore) Set(key string, val []byte, ttl time.Duration) error {
	if key == "" {
		return ErrEmptyKey
	}

	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}

	shard := ms.GetShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	shard.data[key] = MemoryEntry{
		value:     val,
		expiresAt: exp,
	}

	if evictedKey, evicted := shard.lru.add(key); evicted {
		delete(shard.data, evictedKey)
		ms.evictions.Add(1)
	}

	return nil
}

func (ms *MemoryStore) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, ErrEmptyKey
	}

	shard := ms.GetShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]

	if !ok {
		ms.misses.Add(1)
		return nil, ErrKeyDoesNotExist
	}

	// Evict lazily if not already deleted
	if !entry.expiresAt.IsZero() && time.Now().After(entry.expiresAt) {
		delete(shard.data, key)
		shard.lru.remove(key)
		ms.misses.Add(1)
		return nil, ErrKeyDoesNotExist
	}

	shard.lru.touch(key)
	ms.hits.Add(1)
	
	return entry.value, nil
}

func (ms *MemoryStore) Delete(key string) error {
	if key == "" {
		return ErrEmptyKey
	}

	shard := ms.GetShard(key)
	shard.mu.Lock()
	delete(shard.data, key)
	shard.lru.remove(key)
	shard.mu.Unlock()

	return nil
}

func (ms *MemoryStore) Keys() []string {
	keys := make([]string, 0)
	for _, shard := range ms.shards {
		shard.mu.Lock()
		for key := range shard.data {
			keys = append(keys, key)
		}
		shard.mu.Unlock()
	}

	slices.Sort(keys)
	return keys
}

func (ms *MemoryStore) Close() {
	ms.closeOnce.Do(func() {
		close(ms.done) 		// Wake up SweepLoop() via case <-ms.done
		ms.wg.Wait()   		// Wait until SweepLoop() actually finishes
	})
}

func (ms *MemoryStore) Size() int {
	var size int
	for _, shard := range ms.shards {
		shard.mu.Lock()
		size += len(shard.data)
		shard.mu.Unlock()
	}
	return size
}

func (ms *MemoryStore) Stats() Metrics {
	hits := ms.hits.Load()
	misses := ms.misses.Load()

	var hitRate float64
	if total := hits + misses; total > 0 {
		hitRate = float64(hits) / float64(total) * 100
	}

	return Metrics{
		Uptime:    time.Since(ms.startedAt),
		Keys:      ms.Size(),
		Hits:      hits,
		Misses:    misses,
		HitRate:   hitRate,
		Evictions: ms.evictions.Load(),
	}
}

func (ms *MemoryStore) GetShard(key string) *Shard {
	const (
		offset64 uint64 = 14695981039346656037
		prime64  uint64 = 1099511628211
	)

	hash := offset64
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= prime64
	}

	// Not necessarily secret info so we get away w/ simple hash
	return ms.shards[hash%uint64(len(ms.shards))] 
}