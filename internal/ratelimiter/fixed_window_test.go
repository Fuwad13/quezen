package ratelimiter

import (
	"testing"
	"time"
)

func TestAllowUpToLimitThenDeny(t *testing.T) {
	rl := NewFixedWindowRateLimiter(3, time.Minute)

	for i := range 3 {
		if ok, _ := rl.Allow("1.2.3.4"); !ok {
			t.Fatalf("request %d denied, want allowed", i+1)
		}
	}

	ok, retryAfter := rl.Allow("1.2.3.4")
	if ok {
		t.Fatal("request over the limit allowed")
	}
	if retryAfter <= 0 || retryAfter > time.Minute {
		t.Fatalf("retryAfter = %v, want in (0, 1m]", retryAfter)
	}

	if ok, _ := rl.Allow("5.6.7.8"); !ok {
		t.Fatal("other client denied, want allowed")
	}
}

func TestRetryAfterIsTimeLeftInWindow(t *testing.T) {
	now := time.Unix(1_000, 0)
	rl := NewFixedWindowRateLimiter(1, time.Minute)
	rl.now = func() time.Time { return now }

	rl.Allow("ip")
	now = now.Add(40 * time.Second)

	ok, retryAfter := rl.Allow("ip")
	if ok {
		t.Fatal("request over the limit allowed")
	}
	if retryAfter != 20*time.Second {
		t.Fatalf("retryAfter = %v, want 20s", retryAfter)
	}
}

func TestResetsAfterWindow(t *testing.T) {
	const window = 50 * time.Millisecond
	rl := NewFixedWindowRateLimiter(1, window)

	if ok, _ := rl.Allow("ip"); !ok {
		t.Fatal("first request denied")
	}
	if ok, _ := rl.Allow("ip"); ok {
		t.Fatal("second request allowed within window")
	}

	time.Sleep(window + 20*time.Millisecond)

	if ok, _ := rl.Allow("ip"); !ok {
		t.Fatal("request after window denied")
	}
}
