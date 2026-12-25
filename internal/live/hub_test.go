package live

import (
	"context"
	"sync"
	"testing"
	"time"
)

func receiveChange(t *testing.T, s Subscription, within time.Duration) (Change, bool) {
	t.Helper()
	select {
	case c := <-s.C():
		return c, true
	case <-time.After(within):
		return Change{}, false
	}
}

func receive(t *testing.T, s Subscription, within time.Duration) (int64, bool) {
	t.Helper()
	c, ok := receiveChange(t, s, within)
	return c.Version, ok
}

func waitFlushed(t *testing.T, h *Hub, queueID int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		flushed := h.topics[queueID].timer == nil
		h.mu.Unlock()
		if flushed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the hub never signalled")
}

func TestHubCoalescesABurst(t *testing.T) {
	h := NewHub(t.Context())
	s := h.Subscribe(1)
	defer s.Close()
	for v := int64(1); v <= 100; v++ {
		h.Publish(1, v)
	}
	got, ok := receive(t, s, time.Second)
	if !ok {
		t.Fatal("no signal after a burst")
	}
	signals := 1
	for {
		v, ok := receive(t, s, 200*time.Millisecond)
		if !ok {
			break
		}
		got = v
		signals++
	}
	if got != 100 {
		t.Fatalf("newest version = %d, want 100", got)
	}
	if signals > 2 {
		t.Fatalf("signals = %d, want at most 2 for one burst", signals)
	}
}

func TestHubWaitsForTheCoalesceWindow(t *testing.T) {
	h := NewHub(t.Context())
	h.coalesce = 200 * time.Millisecond
	s := h.Subscribe(1)
	defer s.Close()
	h.Publish(1, 5)
	if _, ok := receive(t, s, 100*time.Millisecond); ok {
		t.Fatal("signal arrived before the coalesce window ended")
	}
	if v, ok := receive(t, s, time.Second); !ok || v != 5 {
		t.Fatalf("signal = %d, %v; want 5", v, ok)
	}
}

func TestHubTopicsArePerQueue(t *testing.T) {
	h := NewHub(t.Context())
	a, b := h.Subscribe(1), h.Subscribe(2)
	defer a.Close()
	defer b.Close()
	h.Publish(1, 7)
	if v, ok := receive(t, a, time.Second); !ok || v != 7 {
		t.Fatalf("queue 1 signal = %d, %v; want 7", v, ok)
	}
	if _, ok := receive(t, b, 200*time.Millisecond); ok {
		t.Fatal("queue 2 got a signal for queue 1")
	}
}

func TestHubSignalsEverySubscriber(t *testing.T) {
	h := NewHub(t.Context())
	subs := make([]Subscription, 5)
	for i := range subs {
		subs[i] = h.Subscribe(3)
		defer subs[i].Close()
	}
	h.Publish(3, 9)
	for i, s := range subs {
		if v, ok := receive(t, s, time.Second); !ok || v != 9 {
			t.Fatalf("subscriber %d signal = %d, %v; want 9", i, v, ok)
		}
	}
}

func TestHubCloseDropsTheTopic(t *testing.T) {
	h := NewHub(t.Context())
	s := h.Subscribe(1)
	s.Close()
	s.Close()
	h.mu.Lock()
	n := len(h.topics)
	h.mu.Unlock()
	if n != 0 {
		t.Fatalf("topics = %d after the last subscriber closed, want 0", n)
	}
	h.Publish(1, 2)
}

func TestHubResyncSignalsEveryQueue(t *testing.T) {
	h := NewHub(t.Context())
	a, b := h.Subscribe(1), h.Subscribe(2)
	defer a.Close()
	defer b.Close()
	h.Resync()
	for _, s := range []Subscription{a, b} {
		if _, ok := receive(t, s, time.Second); !ok {
			t.Fatal("resync did not signal a queue")
		}
	}
}

func TestHubResyncAsksForAFreshView(t *testing.T) {
	h := NewHub(t.Context())
	s := h.Subscribe(1)
	defer s.Close()
	h.Publish(1, 5)
	if v, ok := receive(t, s, time.Second); !ok || v != 5 {
		t.Fatalf("signal = %d, %v; want 5", v, ok)
	}
	h.Resync()
	if v, ok := receive(t, s, time.Second); !ok || v != 0 {
		t.Fatalf("signal after a resync = %d, %v; want 0", v, ok)
	}
	h.Publish(1, 6)
	if v, ok := receive(t, s, time.Second); !ok || v != 6 {
		t.Fatalf("signal after the next change = %d, %v; want 6", v, ok)
	}
}

func TestHubResyncAndPublishInOneWindow(t *testing.T) {
	tests := []struct {
		name   string
		signal func(h *Hub)
		want   int64
	}{
		{"resync first", func(h *Hub) { h.Resync(); h.Publish(1, 6) }, 6},
		{"publish first", func(h *Hub) { h.Publish(1, 6); h.Resync() }, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHub(t.Context())
			s := h.Subscribe(1)
			defer s.Close()
			tt.signal(h)
			if v, ok := receive(t, s, time.Second); !ok || v != tt.want {
				t.Fatalf("signal = %d, %v; want %d", v, ok, tt.want)
			}
			if v, ok := receive(t, s, 200*time.Millisecond); ok {
				t.Fatalf("second signal = %d, want one", v)
			}
		})
	}
}

func TestHubKeepsTheEarliestChangeTime(t *testing.T) {
	publish := func(version int64) func(*testing.T, *Hub) {
		return func(_ *testing.T, h *Hub) { h.Publish(1, version) }
	}
	resync := func(_ *testing.T, h *Hub) { h.Resync() }
	unread := func(t *testing.T, h *Hub) { waitFlushed(t, h, 1) }
	tests := []struct {
		name    string
		before  []func(*testing.T, *Hub)
		after   []func(*testing.T, *Hub)
		version int64
	}{
		{"two publishes in one window", nil, []func(*testing.T, *Hub){publish(6)}, 6},
		{"a publish after an unread one", nil, []func(*testing.T, *Hub){unread, publish(6)}, 6},
		{"a resync in the same window", nil, []func(*testing.T, *Hub){resync}, 0},
		{"a resync earlier in the window", []func(*testing.T, *Hub){resync}, nil, 5},
		{"a resync after an unread publish", nil, []func(*testing.T, *Hub){unread, resync}, 0},
		{"a publish after an unread resync", []func(*testing.T, *Hub){resync, unread}, nil, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHub(t.Context())
			h.coalesce = 100 * time.Millisecond
			s := h.Subscribe(1)
			defer s.Close()
			for _, step := range tt.before {
				step(t, h)
			}
			time.Sleep(20 * time.Millisecond)
			earliest := time.Now()
			h.Publish(1, 5)
			latest := time.Now()
			time.Sleep(20 * time.Millisecond)
			for _, step := range tt.after {
				step(t, h)
			}
			waitFlushed(t, h, 1)
			c, ok := receiveChange(t, s, time.Second)
			if !ok || c.Version != tt.version {
				t.Fatalf("change = %+v, %v; want version %d", c, ok, tt.version)
			}
			if c.At.Before(earliest) || c.At.After(latest) {
				t.Fatalf("change time is %v after the first publish, want its own time", c.At.Sub(earliest))
			}
		})
	}
}

func TestHubTimesTheNextChangeAfresh(t *testing.T) {
	h := NewHub(t.Context())
	s := h.Subscribe(1)
	defer s.Close()
	for version := int64(5); version <= 6; version++ {
		earliest := time.Now()
		h.Publish(1, version)
		latest := time.Now()
		c, ok := receiveChange(t, s, time.Second)
		if !ok || c.Version != version {
			t.Fatalf("change = %+v, %v; want version %d", c, ok, version)
		}
		if c.At.Before(earliest) || c.At.After(latest) {
			t.Fatalf("version %d is timed %v after its publish, want its own time", version, c.At.Sub(earliest))
		}
	}
}

func TestHubResyncHasNoChangeTime(t *testing.T) {
	h := NewHub(t.Context())
	s := h.Subscribe(1)
	defer s.Close()
	resync := func() {
		t.Helper()
		h.Resync()
		if c, ok := receiveChange(t, s, time.Second); !ok || c.Version != 0 || !c.At.IsZero() {
			t.Fatalf("change after a resync = %+v, %v; want version 0 and no time", c, ok)
		}
	}
	resync()
	h.Publish(1, 5)
	if c, ok := receiveChange(t, s, time.Second); !ok || c.Version != 5 || c.At.IsZero() {
		t.Fatalf("change = %+v, %v; want version 5 with a time", c, ok)
	}
	resync()
}

func TestHubDoneFollowsItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	h := NewHub(ctx)
	select {
	case <-h.Done():
		t.Fatal("done before cancel")
	default:
	}
	cancel()
	select {
	case <-h.Done():
	case <-time.After(time.Second):
		t.Fatal("not done after cancel")
	}
}

func TestGroupSharesOneCall(t *testing.T) {
	var g Group[int]
	var mu sync.Mutex
	calls := 0
	release := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]int, 10)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _ = g.Do(1, 0, func() (int, int64, error) {
				mu.Lock()
				calls++
				mu.Unlock()
				<-release
				return 42, 5, nil
			})
		}()
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
	for i, r := range results {
		if r != 42 {
			t.Fatalf("result %d = %d, want 42", i, r)
		}
	}
	if v, _ := g.Do(1, 5, func() (int, int64, error) { return 7, 6, nil }); v != 42 {
		t.Fatalf("a later call for version 5 = %d, want the stored 42", v)
	}
	if v, _ := g.Do(1, 6, func() (int, int64, error) { return 7, 6, nil }); v != 7 {
		t.Fatalf("a later call for version 6 = %d, want a fresh 7", v)
	}
	if v, _ := g.Do(1, 0, func() (int, int64, error) { return 8, 6, nil }); v != 8 {
		t.Fatalf("a call with no version = %d, want a fresh 8", v)
	}
}
