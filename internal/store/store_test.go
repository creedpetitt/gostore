package store

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestKeys_ReturnsAllKeysSorted(t *testing.T) {
	store := NewMemoryStore(Config{})

	_ = store.Set("Charlie", []byte("3"), 0)
	_ = store.Set("Bravo", []byte("2"), 0)
	_ = store.Set("Alpha", []byte("1"), 0)

	got := store.Keys()
	want := []string{"Alpha", "Bravo", "Charlie"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestKeys_EmptyStore(t *testing.T) {
	store := NewMemoryStore(Config{})

	got := store.Keys()
	want := []string{}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want empty slice", got)
	}
}

func TestGetSet_EmptyKeys(t *testing.T) {
	store := NewMemoryStore(Config{})

	if _, err := store.Get(""); !errors.Is(err, ErrEmptyKey) {
		t.Errorf("got %v, want ErrEmptyKey", err)
	}
}

func TestGetSet_Handshake(t *testing.T) {
	store := NewMemoryStore(Config{})

	_ = store.Set("malenia", []byte("erdtree"), NoExpiration)

	if val, err := store.Get("malenia"); err != nil || !bytes.Equal(val, []byte("erdtree")) {
		t.Errorf("Get(malenia) = (%q, %v), want (%q, nil)", val, err, "erdtree")
	}

	if val, err := store.Get("rykard"); !errors.Is(err, ErrKeyDoesNotExist) || val != nil {
		t.Errorf("Get(rykard) = (%v, %v), want (nil, ErrKeyDoesNotExist)", val, err)
	}
}
func TestSweeper_DeletesExpiredKeys(t *testing.T) {
	s := NewMemoryStore(Config{
		ShardCount:    4,
		SweepInterval: 10 * time.Millisecond,
	})
	t.Cleanup(s.Close)

	if err := s.Set("temp", []byte("val"), 20*time.Millisecond); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	if err := s.Set("keep", []byte("val"), NoExpiration); err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Wait long enough for TTL to expire and sweeper to tick
	time.Sleep(60 * time.Millisecond)

	if got := s.Size(); got != 1 {
		t.Fatalf("Size() = %d, want 1 (expired key was not swept)", got)
	}
}

func TestClose_Idempotent(t *testing.T) {
	s := NewMemoryStore(Config{SweepInterval: 10 * time.Millisecond})
	s.Close()
	s.Close() // Should not panic
}

func TestLRU_EvictsLeastRecentlyUsed(t *testing.T) {
	s := NewMemoryStore(Config{
		ShardCount: 1,
		MaxKeys:    2,
	})
	t.Cleanup(s.Close)

	_ = s.Set("a", []byte("1"), 0)
	_ = s.Set("b", []byte("2"), 0)

	if _, err := s.Get("a"); err != nil {
		t.Fatalf("Get(a) failed: %v", err)
	}

	_ = s.Set("c", []byte("3"), 0)

	if _, err := s.Get("b"); err != ErrKeyDoesNotExist {
		t.Fatalf("expected 'b' to be evicted, got err: %v", err)
	}
	if _, err := s.Get("a"); err != nil {
		t.Fatalf("expected 'a' to still exist, got err: %v", err)
	}
	if got := s.Size(); got != 2 {
		t.Fatalf("Size() = %d, want 2", got)
	}
}

func TestMemoryStore_ConcurrentStress(t *testing.T) {
	s := NewMemoryStore(Config{
		ShardCount:    32,
		MaxKeys:       50,
		SweepInterval: 5 * time.Millisecond,
	})
	t.Cleanup(s.Close)

	const workers = 32
	const opsPerWorker = 500

	var wg sync.WaitGroup
	wg.Add(workers)

	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				key := fmt.Sprintf("key-%d", i%100)
				switch i % 4 {
				case 0:
					_ = s.Set(key, []byte("payload"), 10*time.Millisecond)
				case 1:
					_, _ = s.Get(key)
				case 2:
					_ = s.Delete(key)
				case 3:
					_ = s.Size()
				}
			}
		}(w)
	}

	wg.Wait()
}

func BenchmarkMemoryStore_Parallel(b *testing.B) {
	for _, shards := range []int{1, 32} {
		b.Run(fmt.Sprintf("Shards_%d", shards), func(b *testing.B) {
			s := NewMemoryStore(Config{
				ShardCount: shards,
				MaxKeys:    1000,
			})
			b.Cleanup(s.Close)

			keys := make([]string, 1024)
			for i := range keys {
				keys[i] = fmt.Sprintf("key-%d", i)
				_ = s.Set(keys[i], []byte("value"), 0)
			}

			val := []byte("value")
			var workerID atomic.Uint64
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				i := int(workerID.Add(1) * 131)
				for pb.Next() {
					k := keys[i&1023]
					if i%5 == 0 {
						_ = s.Set(k, val, 0)
					} else {
						_, _ = s.Get(k)
					}
					i++
				}
			})
		})
	}
}