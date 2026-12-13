package ratelimiter

import (
	"sync"
	"time"
)

type window struct {
	start time.Time
	count int
}

// FixedWindowRateLimiter allows limit requests per key in each window. State
// is kept in memory, so limits are per process.
type FixedWindowRateLimiter struct {
	mu      sync.Mutex
	clients map[string]*window
	limit   int
	window  time.Duration
	now     func() time.Time
}

func NewFixedWindowRateLimiter(limit int, w time.Duration) *FixedWindowRateLimiter {
	return &FixedWindowRateLimiter{
		clients: make(map[string]*window),
		limit:   limit,
		window:  w,
		now:     time.Now,
	}
}

func (rl *FixedWindowRateLimiter) Allow(key string) (bool, time.Duration) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := rl.now()
	c, ok := rl.clients[key]
	if !ok || now.Sub(c.start) >= rl.window {
		c = &window{start: now}
		rl.clients[key] = c
		// Drop the entry once its window ends so idle clients don't pile up.
		time.AfterFunc(rl.window, func() { rl.evict(key, c) })
	}

	if c.count < rl.limit {
		c.count++
		return true, 0
	}

	return false, rl.window - now.Sub(c.start)
}

// evict removes key only if it still holds the window w, so a newer window
// started for the same key is not cleared early.
func (rl *FixedWindowRateLimiter) evict(key string, w *window) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if rl.clients[key] == w {
		delete(rl.clients, key)
	}
}
