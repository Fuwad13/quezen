package ratelimiter

import (
	"testing"
	"time"
)

func TestMemoryStoreDropsTheOldestKeyAtTheCap(t *testing.T) {
	t.Parallel()
	s := NewMemoryStore()
	s.capacity = 3
	for _, key := range []string{"a", "b", "c", "d"} {
		take(t, s, enforced(key, 2, time.Minute))
	}

	wantAllowed(t, take(t, s, enforced("a", 2, time.Minute))[0], 1)
	wantAllowed(t, take(t, s, enforced("d", 2, time.Minute))[0], 0)
	if len(s.entries) != 3 || s.order.Len() != 3 {
		t.Fatalf("store holds %d entries and %d keys, want 3", len(s.entries), s.order.Len())
	}
}

func TestMemoryStoreKeepsKeysInUse(t *testing.T) {
	t.Parallel()
	s := NewMemoryStore()
	s.capacity = 2
	for _, key := range []string{"a", "b", "a", "c"} {
		take(t, s, enforced(key, 5, time.Minute))
	}

	wantAllowed(t, take(t, s, enforced("a", 5, time.Minute))[0], 2)
}

func TestMemoryStoreForgetsRefilledKeys(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000, 0)
	s := NewMemoryStore()
	s.now = func() time.Time { return now }
	take(t, s, enforced("long", 1, time.Hour))
	take(t, s, enforced("short", 1, time.Minute))

	now = now.Add(time.Minute)
	take(t, s)

	if _, ok := s.entries["long"]; !ok || len(s.entries) != 1 || s.order.Len() != 1 {
		t.Fatalf("store holds %d entries, want only the key still refilling", len(s.entries))
	}

	now = now.Add(time.Hour)
	take(t, s)

	if len(s.entries) != 0 || s.order.Len() != 0 {
		t.Fatalf("store holds %d entries and %d keys, want none", len(s.entries), s.order.Len())
	}
}

func TestMemoryStoreWaitsAtMostOneWindowWhenTheClockStepsBack(t *testing.T) {
	t.Parallel()
	now := time.Unix(10_000, 0)
	s := NewMemoryStore()
	s.now = func() time.Time { return now }
	take(t, s, enforced("a", 1, time.Minute))

	now = now.Add(-time.Hour)
	refused := take(t, s, enforced("a", 1, time.Minute))[0]
	if refused.OK || refused.RetryAfter > time.Minute {
		t.Fatalf("after the clock stepped back = %+v, want a wait of at most a minute", refused)
	}

	now = now.Add(refused.RetryAfter)
	wantAllowed(t, take(t, s, enforced("a", 1, time.Minute))[0], 0)
}

func TestMemoryStoreForgetsLeases(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000, 0)
	s := NewMemoryStore()
	s.now = func() time.Time { return now }
	wantKeys := func(want int) {
		t.Helper()
		if len(s.entries) != want || s.order.Len() != want {
			t.Fatalf("store holds %d entries and %d keys, want %d", len(s.entries), s.order.Len(), want)
		}
	}

	first, second := Lease{Key: "a", ID: "1"}, Lease{Key: "a", ID: "2"}
	hold(t, s, first, 2, time.Minute)
	hold(t, s, second, 2, time.Minute)
	release(t, s, first)
	wantKeys(1)
	release(t, s, second)
	wantKeys(0)
	release(t, s, second)

	hold(t, s, first, 1, time.Minute)
	now = now.Add(time.Minute)
	hold(t, s, Lease{Key: "b", ID: "3"}, 1, time.Minute)
	wantKeys(1)
}

func TestMemoryStoreCapsLeaseKeys(t *testing.T) {
	t.Parallel()
	s := NewMemoryStore()
	s.capacity = 3
	for _, key := range []string{"a", "b", "c", "d"} {
		hold(t, s, Lease{Key: key, ID: "1"}, 1, time.Minute)
	}

	if len(s.entries) != 3 || s.order.Len() != 3 {
		t.Fatalf("store holds %d entries and %d keys, want 3", len(s.entries), s.order.Len())
	}
	wantNoRoom(t, s, Lease{Key: "d", ID: "2"}, 1)
}
