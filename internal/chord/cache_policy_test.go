package chord

import "testing"

func TestCachePolicy(t *testing.T) {
	for _, name := range []string{"lru", "direct-mapped", "otter"} {
		f, err := CachePolicy(name)
		if err != nil {
			t.Fatalf("CachePolicy(%q): %v", name, err)
		}
		s, err := f(16, 0)
		if err != nil {
			t.Fatalf("%s factory: %v", name, err)
		}
		s.Set("k", "v")
		expectGet(t, s, "k", "v", true)
		s.Close()
	}
	if _, err := CachePolicy("fifo"); err == nil {
		t.Fatal("expected an error for an unknown policy")
	}
}
