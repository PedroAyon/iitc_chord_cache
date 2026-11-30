package chord

import "testing"

func newTestLRU(t *testing.T, capacity int) CacheStore {
	t.Helper()
	s, err := NewLRUStore(capacity, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func expectGet(t *testing.T, s CacheStore, key, want string, wantOK bool) {
	t.Helper()
	got, ok := s.Get(key)
	if ok != wantOK || got != want {
		t.Fatalf("Get(%q) = %q, %v; want %q, %v", key, got, ok, want, wantOK)
	}
}

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	s := newTestLRU(t, 2)
	s.Set("a", "1")
	s.Set("b", "2")
	s.Get("a")
	s.Set("c", "3")

	expectGet(t, s, "b", "", false)
	expectGet(t, s, "a", "1", true)
	expectGet(t, s, "c", "3", true)
	if s.Size() != 2 {
		t.Fatalf("Size() = %d, want 2", s.Size())
	}
}

func TestLRUUpdateRefreshesEntry(t *testing.T) {
	s := newTestLRU(t, 2)
	s.Set("a", "1")
	s.Set("b", "2")
	s.Set("a", "10")
	s.Set("c", "3")

	expectGet(t, s, "a", "10", true)
	expectGet(t, s, "b", "", false)
}

func TestLRUDeleteAndClear(t *testing.T) {
	s := newTestLRU(t, 3)
	s.Set("a", "1")
	s.Set("b", "2")
	s.Delete("a")
	s.Delete("missing")
	expectGet(t, s, "a", "", false)
	if s.Size() != 1 {
		t.Fatalf("Size() = %d, want 1", s.Size())
	}

	s.Clear()
	expectGet(t, s, "b", "", false)
	if s.Size() != 0 {
		t.Fatalf("Size() = %d, want 0", s.Size())
	}
	s.Set("c", "3")
	expectGet(t, s, "c", "3", true)
}

func TestLRURejectsNonPositiveCapacity(t *testing.T) {
	if _, err := NewLRUStore(0, 0); err == nil {
		t.Fatal("expected an error for capacity 0")
	}
}
