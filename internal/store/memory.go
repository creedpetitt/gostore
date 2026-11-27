package store

import (
	"slices"
	"sync"
	"time"
)

type MemoryEntry struct {
	value 		[]byte
	expiresAt	time.Time
}

type MemoryStore struct {
	mutex 	sync.Mutex
	data 	map[string]MemoryEntry
	config 	Config
}

func NewMemoryStore(cfg Config) *MemoryStore {
	return &MemoryStore{
		data: make(map[string]MemoryEntry),
		config: cfg,
	}
}

func (ms *MemoryStore) Set(key string, val []byte, ttl time.Duration) error {
	if key == "" {
		return ErrEmptyKey
	}

	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}

	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	// Reject new keys if at capacity; however, overwriting IS allowed
	// MaxKeys = 0 means no limit
	if _, exists := ms.data[key]; !exists && len(ms.data) >= ms.config.MaxKeys && ms.config.MaxKeys > 0 {
		return ErrFullCapacity
	}

	ms.data[key] = MemoryEntry{
		value:     val,
		expiresAt: exp,
	}

	return nil
}

func (ms *MemoryStore) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, ErrEmptyKey
	}

	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	entry, ok := ms.data[key]

	if !ok {
		return nil, ErrKeyDoesNotExist
	}

	// Evict lazily if not already deleted
	if !entry.expiresAt.IsZero() && time.Now().After(entry.expiresAt) {
		_ = ms.Delete(key)
		return nil, ErrKeyDoesNotExist
	}

	return entry.value, nil
}

func (ms *MemoryStore) Delete(key string) error {
	if key == "" {
		return ErrEmptyKey
	}

	ms.mutex.Lock()
	delete(ms.data, key)
	ms.mutex.Unlock()

	return nil
}

func (ms *MemoryStore) Keys() []string {
	ms.mutex.Lock()
	keys := make([]string, 0, len(ms.data))
	for key := range ms.data {
		keys = append(keys, key)
	}
	ms.mutex.Unlock()

	slices.Sort(keys)
	return keys
}

func (ms *MemoryStore) Size() int {
	ms.mutex.Lock()
	defer ms.mutex.Unlock()
	return len(ms.data)
}
