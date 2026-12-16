package live

import "sync"

type Group[T any] struct {
	mu    sync.Mutex
	calls map[int64]*call[T]
}

type call[T any] struct {
	done chan struct{}
	val  T
	err  error
}

func (g *Group[T]) Do(key int64, fn func() (T, error)) (T, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[int64]*call[T]{}
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.val, c.err
	}
	c := &call[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()
	c.val, c.err = fn()
	return c.val, c.err
}
