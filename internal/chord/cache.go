package chord

import (
	"fmt"
	"math/big"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

// CacheStore is the backend behind Cache. Keys are the 160-bit KeyID as a string,
// values are owner addresses. Implementations must be safe for concurrent use and
// are responsible for their own capacity bound and entry expiry.
type CacheStore interface {
	Get(key string) (string, bool)
	Set(key, value string)
	Delete(key string)
	Size() int
	Clear()
	Close()
}

// CacheStoreFactory builds a CacheStore with the given capacity and entry TTL.
// A ttl <= 0 passed to a CacheStoreFactory means entries do not expire.
type CacheStoreFactory func(capacity int, ttl time.Duration) (CacheStore, error)

// DefaultCacheStore is used when Config.CacheStore is nil.
var DefaultCacheStore CacheStoreFactory = NewLRUStore

var cachePolicies = map[string]CacheStoreFactory{
	"lru":           NewLRUStore,
	"direct-mapped": NewDirectMappedStore,
	"otter":         NewOtterStore,
}

// CachePolicyNames returns the registered cache policy names, sorted.
func CachePolicyNames() []string {
	names := make([]string, 0, len(cachePolicies))
	for name := range cachePolicies {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// CachePolicy returns the CacheStoreFactory registered under name.
func CachePolicy(name string) (CacheStoreFactory, error) {
	f, ok := cachePolicies[name]
	if !ok {
		return nil, fmt.Errorf("unknown cache policy %q (valid: %s)", name, strings.Join(CachePolicyNames(), ", "))
	}
	return f, nil
}

// Cache maps a KeyID to the address of the node that was responsible for it.
type Cache struct {
	enabled      bool
	store        CacheStore
	hits, misses atomic.Int64
}

// NewCache returns a cache backed by a store from factory (DefaultCacheStore if nil).
// When disabled, no store is built and every method is a no-op.
func NewCache(enabled bool, capacity int, ttl time.Duration, factory CacheStoreFactory) (*Cache, error) {
	c := &Cache{enabled: enabled}
	if !enabled {
		return c, nil
	}
	if factory == nil {
		factory = DefaultCacheStore
	}
	store, err := factory(capacity, ttl)
	if err != nil {
		return nil, err
	}
	c.store = store
	return c, nil
}

func (c *Cache) Enabled() bool { return c.enabled }

func (c *Cache) Get(key *big.Int) (string, bool) {
	if !c.enabled {
		return "", false
	}
	return c.store.Get(string(IDBytes(key)))
}

func (c *Cache) Set(key *big.Int, ownerAddr string) {
	if c.enabled {
		c.store.Set(string(IDBytes(key)), ownerAddr)
	}
}

func (c *Cache) Delete(key *big.Int) {
	if c.enabled {
		c.store.Delete(string(IDBytes(key)))
	}
}

func (c *Cache) Size() int {
	if !c.enabled {
		return 0
	}
	return c.store.Size()
}

// Flush clears all entries and resets hit/miss counters.
func (c *Cache) Flush() {
	if c.enabled {
		c.store.Clear()
	}
	c.hits.Store(0)
	c.misses.Store(0)
}

func (c *Cache) Close() {
	if c.enabled {
		c.store.Close()
	}
}
