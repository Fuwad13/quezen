package ratelimiter

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newRedisLimiter(t *testing.T, limit int, w time.Duration) (*RedisFixedWindowRateLimiter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisFixedWindowRateLimiter(client, limit, w), mr
}

func TestRedisAllowUpToLimitThenDeny(t *testing.T) {
	ctx := t.Context()
	rl, mr := newRedisLimiter(t, 2, time.Minute)

	for i := range 2 {
		if ok, _, err := rl.Allow(ctx, "1.2.3.4"); !ok || err != nil {
			t.Fatalf("request %d = %v, %v; want allowed", i+1, ok, err)
		}
	}

	mr.FastForward(20 * time.Second)

	ok, retryAfter, err := rl.Allow(ctx, "1.2.3.4")
	if ok || err != nil {
		t.Fatalf("Allow() = %v, %v; want denied", ok, err)
	}
	if retryAfter != 40*time.Second {
		t.Fatalf("retryAfter = %v, want 40s", retryAfter)
	}

	if ok, _, _ := rl.Allow(ctx, "5.6.7.8"); !ok {
		t.Fatal("other client denied, want allowed")
	}
}

func TestRedisResetsAfterWindow(t *testing.T) {
	ctx := t.Context()
	rl, mr := newRedisLimiter(t, 1, time.Minute)

	rl.Allow(ctx, "ip")
	if ok, _, _ := rl.Allow(ctx, "ip"); ok {
		t.Fatal("second request allowed within window")
	}

	mr.FastForward(time.Minute)

	if ok, _, err := rl.Allow(ctx, "ip"); !ok || err != nil {
		t.Fatalf("Allow() = %v, %v; want allowed after window", ok, err)
	}
}

func TestRedisErrorAllowsRequest(t *testing.T) {
	rl, mr := newRedisLimiter(t, 1, time.Minute)
	mr.Close()

	ok, _, err := rl.Allow(t.Context(), "ip")
	if !ok || err == nil {
		t.Fatalf("Allow() = %v, %v; want allowed with error", ok, err)
	}
}
