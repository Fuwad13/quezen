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
	done    chan struct{}
	val     T
	version int64
	err     error
}

type result[T any] struct {
	val     T
	version int64
	at      time.Time
}

func (g *Group[T]) Do(key, atLeast int64, fn func() (T, int64, error)) (T, error) {
	for {
		v, version, shared, err := g.do(key, atLeast, fn)
		if err != nil || !shared || version >= atLeast {
			return v, err
		}
	}
}

func (g *Group[T]) do(key, atLeast int64, fn func() (T, int64, error)) (v T, version int64, shared bool, err error) {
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
		return r.val, r.version, true, nil
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.val, c.version, true, c.err
	}
	c := &call[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.calls, key)
		if c.err == nil {
			g.last[key] = result[T]{val: c.val, version: c.version, at: time.Now()}
		}
		g.mu.Unlock()
		close(c.done)
	}()
	c.val, c.version, c.err = fn()
	return c.val, c.version, false, c.err
}
