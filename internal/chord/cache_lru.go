package chord

import (
	"fmt"
	"sync"
	"time"
)

type lruNode struct {
	key, value string
	prev, next *lruNode
}

// Doubly linked list ordered from most (head.next) to least (tail.prev) recently used.
type lruStore struct {
	mu       sync.Mutex
	capacity int
	items    map[string]*lruNode
	head     lruNode
	tail     lruNode
}

func NewLRUStore(capacity int, _ time.Duration) (CacheStore, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("lru cache capacity must be positive, got %d", capacity)
	}
	s := &lruStore{capacity: capacity}
	s.reset()
	return s, nil
}

func (s *lruStore) reset() {
	s.items = make(map[string]*lruNode, s.capacity)
	s.head.next = &s.tail
	s.tail.prev = &s.head
}

func (s *lruStore) unlink(n *lruNode) {
	n.prev.next = n.next
	n.next.prev = n.prev
}

func (s *lruStore) pushFront(n *lruNode) {
	n.prev = &s.head
	n.next = s.head.next
	s.head.next.prev = n
	s.head.next = n
}

func (s *lruStore) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.items[key]
	if !ok {
		return "", false
	}
	s.unlink(n)
	s.pushFront(n) // Now n is the most recently accessed
	return n.value, true
}

func (s *lruStore) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.items[key]; ok {
		n.value = value
		s.unlink(n)
		s.pushFront(n)
		return
	}
	if len(s.items) == s.capacity {
		oldest := s.tail.prev
		s.unlink(oldest)
		delete(s.items, oldest.key) // Delete oldest from the hash map
	}
	n := &lruNode{key: key, value: value}
	s.pushFront(n)
	s.items[key] = n
}

func (s *lruStore) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.items[key]; ok {
		s.unlink(n)
		delete(s.items, key)
	}
}

func (s *lruStore) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items)
}

func (s *lruStore) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reset()
}

func (s *lruStore) Close() {}
