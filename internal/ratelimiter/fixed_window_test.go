package ratelimiter

import (
	"context"
	"testing"
	"time"
)

func TestAllowUpToLimitThenDeny(t *testing.T) {
	ctx := t.Context()
	rl := NewFixedWindowRateLimiter(ctx, 3, time.Minute)

	for i := range 3 {
		if ok, _, _ := rl.Allow(ctx, "1.2.3.4"); !ok {
			t.Fatalf("request %d denied, want allowed", i+1)
		}
	}

	ok, retryAfter, err := rl.Allow(ctx, "1.2.3.4")
	if ok || err != nil {
		t.Fatalf("Allow() = %v, %v; want denied", ok, err)
	}
	if retryAfter <= 0 || retryAfter > time.Minute {
		t.Fatalf("retryAfter = %v, want in (0, 1m]", retryAfter)
	}

	if ok, _, _ := rl.Allow(ctx, "5.6.7.8"); !ok {
		t.Fatal("other client denied, want allowed")
	}
}

func TestRetryAfterIsTimeLeftInWindow(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1_000, 0)
	rl := NewFixedWindowRateLimiter(ctx, 1, time.Minute)
	rl.now = func() time.Time { return now }

	rl.Allow(ctx, "ip")
	now = now.Add(40 * time.Second)

	ok, retryAfter, _ := rl.Allow(ctx, "ip")
	if ok {
		t.Fatal("request over the limit allowed")
	}
	if retryAfter != 20*time.Second {
		t.Fatalf("retryAfter = %v, want 20s", retryAfter)
	}
}

func TestResetsAfterWindow(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1_000, 0)
	rl := NewFixedWindowRateLimiter(ctx, 1, time.Minute)
	rl.now = func() time.Time { return now }

	if ok, _, _ := rl.Allow(ctx, "ip"); !ok {
		t.Fatal("first request denied")
	}
	if ok, _, _ := rl.Allow(ctx, "ip"); ok {
		t.Fatal("second request allowed within window")
	}

	now = now.Add(time.Minute)

	if ok, _, _ := rl.Allow(ctx, "ip"); !ok {
		t.Fatal("request after window denied")
	}
}

func TestSweepRemovesExpiredWindows(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1_000, 0)
	rl := NewFixedWindowRateLimiter(ctx, 1, time.Minute)
	rl.now = func() time.Time { return now }

	rl.Allow(ctx, "old")
	now = now.Add(30 * time.Second)
	rl.Allow(ctx, "new")
	now = now.Add(30 * time.Second)

	rl.sweep()

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if _, ok := rl.clients["old"]; ok {
		t.Fatal("expired window not swept")
	}
	if _, ok := rl.clients["new"]; !ok {
		t.Fatal("live window swept")
	}
}

func TestCleanupStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rl := &FixedWindowRateLimiter{clients: map[string]*window{}, limit: 1, window: time.Millisecond, now: time.Now}

	done := make(chan struct{})
	go func() {
		rl.cleanup(ctx)
		close(done)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cleanup did not stop after the context was cancelled")
	}
}
