package chord

import (
	"math/big"
	"testing"
)

func newTestDirectMapped(t *testing.T, capacity int) CacheStore {
	t.Helper()
	s, err := NewDirectMappedStore(capacity, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// With capacity 4: "a" (97) and "e" (101) map to slot 1, "b" (98) to slot 2.

func TestDirectMappedCollisionReplacesSlot(t *testing.T) {
	s := newTestDirectMapped(t, 4)
	s.Set("a", "1")
	s.Set("b", "2")
	s.Set("e", "5")

	expectGet(t, s, "a", "", false)
	expectGet(t, s, "e", "5", true)
	expectGet(t, s, "b", "2", true)
	if s.Size() != 2 {
		t.Fatalf("Size() = %d, want 2", s.Size())
	}
}

func TestDirectMappedGetDoesNotProtectEntry(t *testing.T) {
	s := newTestDirectMapped(t, 4)
	s.Set("a", "1")
	s.Get("a")
	s.Set("e", "5")
	expectGet(t, s, "a", "", false)
}

func TestDirectMappedDeleteOnlyMatchingKey(t *testing.T) {
	s := newTestDirectMapped(t, 4)
	s.Set("a", "1")
	s.Delete("e")
	expectGet(t, s, "a", "1", true)

	s.Delete("a")
	expectGet(t, s, "a", "", false)
	if s.Size() != 0 {
		t.Fatalf("Size() = %d, want 0", s.Size())
	}
}

func TestDirectMappedClear(t *testing.T) {
	s := newTestDirectMapped(t, 4)
	s.Set("a", "1")
	s.Set("b", "2")
	s.Clear()
	expectGet(t, s, "a", "", false)
	expectGet(t, s, "b", "", false)
	if s.Size() != 0 {
		t.Fatalf("Size() = %d, want 0", s.Size())
	}
}

func TestDirectMappedSlotMatchesKeyIDMod(t *testing.T) {
	const capacity = 10007
	s := newTestDirectMapped(t, capacity).(*directMappedStore)
	for _, name := range []string{"file-00000.dat", "file-00042.dat", "file-00499.dat"} {
		id := HashID(name)
		want := new(big.Int).Mod(id, big.NewInt(capacity)).Int64()
		if got := s.slot(string(IDBytes(id))); int64(got) != want {
			t.Fatalf("slot(%s) = %d, want %d", name, got, want)
		}
	}
}

func TestDirectMappedRejectsBadCapacity(t *testing.T) {
	for _, c := range []int{0, -1, maxDirectMappedCapacity + 1} {
		if _, err := NewDirectMappedStore(c, 0); err == nil {
			t.Fatalf("expected an error for capacity %d", c)
		}
	}
}
