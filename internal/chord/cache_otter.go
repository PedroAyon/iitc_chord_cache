package chord

import (
	"time"

	"github.com/maypok86/otter"
)

// otterStore adapts an otter cache to CacheStore.
type otterStore struct {
	c otter.Cache[string, string]
}

// NewOtterStore is a CacheStoreFactory backed by github.com/maypok86/otter.
// A ttl <= 0 builds a cache whose entries never expire (bounded only by capacity).
func NewOtterStore(capacity int, ttl time.Duration) (CacheStore, error) {
	b := otter.MustBuilder[string, string](capacity)
	var (
		c   otter.Cache[string, string]
		err error
	)
	if ttl > 0 {
		c, err = b.WithTTL(ttl).Build()
	} else {
		c, err = b.Build()
	}
	if err != nil {
		return nil, err
	}
	return &otterStore{c: c}, nil
}

func (s *otterStore) Get(key string) (string, bool) { return s.c.Get(key) }
func (s *otterStore) Set(key, value string)         { s.c.Set(key, value) }
func (s *otterStore) Delete(key string)             { s.c.Delete(key) }
func (s *otterStore) Size() int                     { return s.c.Size() }
func (s *otterStore) Clear()                        { s.c.Clear() }
func (s *otterStore) Close()                        { s.c.Close() }
