package store

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type walEntry struct {
	Op        string `json:"op"`            // "SET" or "DEL"
	Key       string `json:"key"`
	Val       []byte `json:"val,omitempty"` 
	ExpiresAt int64  `json:"exp,omitempty"` // 0 = no TTL
}

type WALStore struct {
	Store
	mu   sync.Mutex
	file *os.File
	enc  *json.Encoder
}

func NewWALStore(inner Store, dir string) (*WALStore, error) {
	if err := ensureDir(dir); err != nil {
		return nil, err
	}

	fullPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	// Replay existing records into inner store
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if len(scanner.Bytes()) == 0 {
			continue
		}
		var e walEntry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("wal replay corrupt line: %w", err)
		}

		switch e.Op {
		case "SET":
			var ttl time.Duration
			if e.ExpiresAt > 0 {
				ttl = time.Until(time.Unix(0, e.ExpiresAt))
				if ttl <= 0 {
					continue // Already expired; skip
				}
			}
			_ = inner.Set(e.Key, e.Val, ttl)
		case "DEL":
			_ = inner.Delete(e.Key)
		}
	}
	if err := scanner.Err(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("wal scan failed: %w", err)
	}

	return &WALStore{
		Store: inner,
		file:  f,
		enc:   json.NewEncoder(f),
	}, nil
}

func (w *WALStore) Set(key string, val []byte, ttl time.Duration) error {
	var exp int64
	if ttl > 0 {
		exp = time.Now().Add(ttl).UnixNano()
	}

	w.mu.Lock()
	err := w.enc.Encode(walEntry{Op: "SET", Key: key, Val: val, ExpiresAt: exp})
	w.mu.Unlock()
	if err != nil {
		return err
	}

	return w.Store.Set(key, val, ttl)
}

func (w *WALStore) Delete(key string) error {
	w.mu.Lock()
	err := w.enc.Encode(walEntry{Op: "DEL", Key: key})
	w.mu.Unlock()
	if err != nil {
		return err
	}

	return w.Store.Delete(key)
}

func (w *WALStore) Close() {
	w.mu.Lock()
	_ = w.file.Sync()
	_ = w.file.Close()
	w.mu.Unlock()
	w.Store.Close()
}

func ensureDir(dir string) error {
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s exists and is not a directory", dir)
		}
		return nil
	}
	if os.IsNotExist(err) {
		return os.MkdirAll(dir, 0o755)
	}
	return err
}