package ratelimiter

import (
	"container/list"
	"context"
	"sync"
	"time"
)

const (
	memoryCapacity = 100_000
	sweepEvery     = time.Minute
)

type entry struct {
	key string
	tat int64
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
	if at.Sub(s.swept) >= sweepEvery {
		s.sweep(now)
		s.swept = at
	}

	results := make([]Result, len(takes))
	writes := make([]entry, 0, len(takes))
	refused := false
	for i, t := range takes {
		window := t.Window.Microseconds()
		step := max(1, window/int64(t.Limit))
		tat := now
		if e, ok := s.entries[t.Key]; ok {
			stored := e.Value.(*entry)
			stored.tat = min(stored.tat, now+window)
			tat = max(stored.tat, now)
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
		writes = append(writes, entry{key: t.Key, tat: after})
	}

	if !refused {
		for _, w := range writes {
			s.set(w)
		}
	}
	return results, nil
}

func (s *MemoryStore) set(w entry) {
	if e, ok := s.entries[w.key]; ok {
		e.Value.(*entry).tat = w.tat
		s.order.MoveToBack(e)
		return
	}
	s.entries[w.key] = s.order.PushBack(&w)
	if s.order.Len() > s.capacity {
		s.remove(s.order.Front())
	}
}

func (s *MemoryStore) sweep(now int64) {
	for e := s.order.Front(); e != nil; {
		next := e.Next()
		if e.Value.(*entry).tat <= now {
			s.remove(e)
		}
		e = next
	}
}

func (s *MemoryStore) remove(e *list.Element) {
	delete(s.entries, e.Value.(*entry).key)
	s.order.Remove(e)
}
