package live

import (
	"context"
	"sync"
	"testing"
	"time"
)

func receive(t *testing.T, s Subscription, within time.Duration) (int64, bool) {
	t.Helper()
	select {
	case v := <-s.C():
		return v, true
	case <-time.After(within):
		return 0, false
	}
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
