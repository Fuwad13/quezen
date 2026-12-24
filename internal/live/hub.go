package live

import (
	"context"
	"sync"
	"time"
)

const DefaultCoalesce = 50 * time.Millisecond

type Subscription interface {
	C() <-chan int64
	Close()
}

type Broadcaster interface {
	Subscribe(queueID int64) Subscription
	Publish(queueID, version int64)
	Resync()
	Done() <-chan struct{}
}

type Hub struct {
	ctx      context.Context
	coalesce time.Duration
	mu       sync.Mutex
	topics   map[int64]*topic
}

type topic struct {
	subs   map[*subscription]struct{}
	latest int64
	resync bool
	timer  *time.Timer
}

type subscription struct {
	hub     *Hub
	queueID int64
	c       chan int64
	once    sync.Once
}

func NewHub(ctx context.Context) *Hub {
	return &Hub{ctx: ctx, coalesce: DefaultCoalesce, topics: map[int64]*topic{}}
}

func (h *Hub) Done() <-chan struct{} {
	return h.ctx.Done()
}

func (h *Hub) Subscribe(queueID int64) Subscription {
	s := &subscription{hub: h, queueID: queueID, c: make(chan int64, 1)}
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.topics[queueID]
	if t == nil {
		t = &topic{subs: map[*subscription]struct{}{}}
		h.topics[queueID] = t
	}
	t.subs[s] = struct{}{}
	return s
}

func (h *Hub) Publish(queueID, version int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.topics[queueID]
	if t == nil {
		return
	}
	t.resync = false
	h.schedule(queueID, t, version)
}

func (h *Hub) Resync() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, t := range h.topics {
		t.resync = true
		h.schedule(id, t, 0)
	}
}

func (h *Hub) schedule(queueID int64, t *topic, version int64) {
	if version > t.latest {
		t.latest = version
	}
	if t.timer == nil {
		t.timer = time.AfterFunc(h.coalesce, func() { h.flush(queueID, t) })
	}
}

func (h *Hub) flush(queueID int64, t *topic) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.topics[queueID] != t {
		return
	}
	version := t.latest
	if t.resync {
		version = 0
	}
	t.timer = nil
	for s := range t.subs {
		s.signal(version)
	}
}

func (h *Hub) unsubscribe(s *subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.topics[s.queueID]
	if t == nil {
		return
	}
	delete(t.subs, s)
	if len(t.subs) == 0 {
		if t.timer != nil {
			t.timer.Stop()
		}
		delete(h.topics, s.queueID)
	}
}

func (s *subscription) C() <-chan int64 {
	return s.c
}

func (s *subscription) Close() {
	s.once.Do(func() { s.hub.unsubscribe(s) })
}

func (s *subscription) signal(version int64) {
	select {
	case <-s.c:
	default:
	}
	s.c <- version
}
