package ratelimiter

import (
	"container/list"
	"context"
	"maps"
	"sync"
	"time"
)

const (
	memoryCapacity = 100_000
	sweepEvery     = time.Minute
)

type entry struct {
	key    string
	until  int64
	leases map[string]int64
}

type MemoryStore struct {
	mu       sync.Mutex
	entries  map[string]*list.Element
	order    *list.List
	capacity int
	swept    time.Time
	now      func() time.Time
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries:  make(map[string]*list.Element),
		order:    list.New(),
		capacity: memoryCapacity,
		now:      time.Now,
	}
}

func (s *MemoryStore) Take(_ context.Context, takes []Take) ([]Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	at := s.now()
	now := at.UnixMicro()
	s.sweepIfDue(at)

	results := make([]Result, len(takes))
	writes := make([]entry, 0, len(takes))
	refused := false
	for i, t := range takes {
		window := t.Window.Microseconds()
		step := max(1, window/int64(t.Limit))
		tat := now
		if e, ok := s.entries[t.Key]; ok {
			stored := e.Value.(*entry)
			stored.until = min(stored.until, now+window)
			tat = max(stored.until, now)
		}
		after := tat + step

		if wait := after - now - window; wait > 0 {
			results[i] = Result{
				RetryAfter: time.Duration(wait) * time.Microsecond,
				Reset:      time.Duration(tat-now) * time.Microsecond,
			}
			refused = refused || t.Enforce
			continue
		}
		results[i] = Result{
			OK:        true,
			Remaining: min(int((window-(after-now))/step), t.Limit-1),
			Reset:     time.Duration(after-now) * time.Microsecond,
		}
		writes = append(writes, entry{key: t.Key, until: after})
	}

	if !refused {
		for _, w := range writes {
			s.set(w)
		}
	}
	return results, nil
}

func (s *MemoryStore) Hold(_ context.Context, lease Lease, limit int, enforce bool, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	at := s.now()
	now := at.UnixMicro()
	s.sweepIfDue(at)

	others := 0
	if e, ok := s.entries[lease.Key]; ok {
		leases := e.Value.(*entry).leases
		maps.DeleteFunc(leases, func(_ string, until int64) bool { return until <= now })
		others = len(leases)
		if _, held := leases[lease.ID]; held {
			others--
		}
	}
	room := others < limit
	if room || !enforce {
		s.lease(lease, now+ttl.Microseconds())
	}
	return room, nil
}

func (s *MemoryStore) Renew(_ context.Context, leases []Lease, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	until := s.now().Add(ttl).UnixMicro()
	for _, lease := range leases {
		s.lease(lease, until)
	}
	return nil
}

func (s *MemoryStore) Release(_ context.Context, lease Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if e, ok := s.entries[lease.Key]; ok {
		leases := e.Value.(*entry).leases
		delete(leases, lease.ID)
		if len(leases) == 0 {
			s.remove(e)
		}
	}
	return nil
}

func (s *MemoryStore) lease(lease Lease, until int64) {
	leases := map[string]int64{}
	if e, ok := s.entries[lease.Key]; ok {
		leases = e.Value.(*entry).leases
	}
	leases[lease.ID] = until
	s.set(entry{key: lease.Key, until: until, leases: leases})
}

func (s *MemoryStore) set(w entry) {
	if e, ok := s.entries[w.key]; ok {
		*e.Value.(*entry) = w
		s.order.MoveToBack(e)
		return
	}
	s.entries[w.key] = s.order.PushBack(&w)
	if s.order.Len() > s.capacity {
		s.remove(s.order.Front())
	}
}

func (s *MemoryStore) sweepIfDue(at time.Time) {
	if at.Sub(s.swept) < sweepEvery {
		return
	}
	s.swept = at
	now := at.UnixMicro()
	for e := s.order.Front(); e != nil; {
		next := e.Next()
		if e.Value.(*entry).until <= now {
			s.remove(e)
		}
		e = next
	}
}

func (s *MemoryStore) remove(e *list.Element) {
	delete(s.entries, e.Value.(*entry).key)
	s.order.Remove(e)
}
