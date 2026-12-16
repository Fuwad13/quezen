package live

import (
	"sync"
	"time"
)

const keepResult = 5 * time.Second

type Group[T any] struct {
	mu    sync.Mutex
	calls map[int64]*call[T]
	last  map[int64]result[T]
}

type call[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type result[T any] struct {
	val     T
	version int64
	at      time.Time
}

func (g *Group[T]) Do(key, atLeast int64, fn func() (T, int64, error)) (T, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[int64]*call[T]{}
		g.last = map[int64]result[T]{}
	}
	now := time.Now()
	for k, r := range g.last {
		if now.Sub(r.at) > keepResult {
			delete(g.last, k)
		}
	}
	if r, ok := g.last[key]; ok && atLeast > 0 && r.version >= atLeast {
		g.mu.Unlock()
		return r.val, nil
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.val, c.err
	}
	c := &call[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	var version int64
	defer func() {
		g.mu.Lock()
		delete(g.calls, key)
		if c.err == nil {
			g.last[key] = result[T]{val: c.val, version: version, at: time.Now()}
		}
		g.mu.Unlock()
		close(c.done)
	}()
	c.val, version, c.err = fn()
	return c.val, c.err
}
