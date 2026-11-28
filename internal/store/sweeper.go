package store

import (
	"time"
)

func (ms *MemoryStore) SweepLoop() {
	defer ms.wg.Done()

	ticker := time.NewTicker(ms.config.SweepInterval)
	defer ticker.Stop()

	for {
		select {
			case <-ticker.C:
				ms.Sweep()
			case <-ms.done:
				return
		}
	}
}

func (ms *MemoryStore) Sweep() {
	now := time.Now()
	for _, shard := range ms.shards {
		shard.mu.Lock()
		for key, entry := range shard.data {
			if !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
				delete(shard.data, key)
				shard.lru.remove(key)
			}
		}
		shard.mu.Unlock()
	}
}

func (ms *MemoryStore) Close() {
	ms.closeOnce.Do(func() {
		close(ms.done) 		// Wake up SweepLoop() via case <-ms.done
		ms.wg.Wait()   		// Wait until SweepLoop() actually finishes
	})
}