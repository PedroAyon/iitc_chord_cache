package chord

import (
	"fmt"
	"sync"
	"time"
)

// To ensure that slot always fits into a uint64 without overflowing when performing slot << 8
const maxDirectMappedCapacity = 1 << 32

type directMappedEntry struct {
	key, value string
	used       bool
}

type directMappedStore struct {
	mu    sync.RWMutex
	slots []directMappedEntry
	size  int
}

func NewDirectMappedStore(capacity int, _ time.Duration) (CacheStore, error) {
	if capacity <= 0 || capacity > maxDirectMappedCapacity {
		return nil, fmt.Errorf("direct-mapped cache capacity must be in [1, %d], got %d", maxDirectMappedCapacity, capacity)
	}
	return &directMappedStore{slots: make([]directMappedEntry, capacity)}, nil
}

// slot = (key as a big-endian number) MOD capacity
// slot computes key MOD len(slots) byte by byte, so it never needs a big.Int.
func (s *directMappedStore) slot(key string) int {
	n := uint64(len(s.slots))
	var slot uint64
	for i := 0; i < len(key); i++ {
		slot = (slot<<8 | uint64(key[i])) % n
	}
	return int(slot)
}

func (s *directMappedStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.slots[s.slot(key)]
	if !e.used || e.key != key {
		return "", false
	}
	return e.value, true
}

func (s *directMappedStore) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := &s.slots[s.slot(key)]
	if !e.used {
		s.size++
	}
	*e = directMappedEntry{key: key, value: value, used: true}
}

func (s *directMappedStore) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := &s.slots[s.slot(key)]
	if e.used && e.key == key {
		*e = directMappedEntry{}
		s.size--
	}
}

func (s *directMappedStore) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

func (s *directMappedStore) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.slots)
	s.size = 0
}

func (s *directMappedStore) Close() {}
