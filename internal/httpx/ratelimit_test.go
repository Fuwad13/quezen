package httpx

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func TestRateLimitRefuses(t *testing.T) {
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	limiter := ratelimiter.New(rules, nil, zap.NewNop().Sugar())
	served := 0
	h := RateLimit(limiter, nil, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests || served != 1 {
		t.Fatalf("status = %d, served = %d, want 429 after one served request", rec.Code, served)
	}
	if got := rec.Header().Get("Retry-After"); got != "60" {
		t.Fatalf("Retry-After = %q, want 60", got)
	}
	if p := decodeProblem(t, rec); p.Code != "rate_limited" || p.Status != http.StatusTooManyRequests {
		t.Fatalf("problem = %+v, want rate_limited 429", p)
	}
}

func TestRetryAfterIsAtLeastOneSecond(t *testing.T) {
	for _, wait := range []time.Duration{0, 10 * time.Millisecond} {
		rec := httptest.NewRecorder()
		WriteRateLimited(rec, httptest.NewRequest(http.MethodGet, "/", nil), ratelimiter.Decision{RetryAfter: wait})
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Errorf("wait %v: Retry-After = %q, want 1", wait, got)
		}
	}
}

func testUser(r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.Header.Get("X-Test-User"))
	return id, err == nil
}

func statusFor(h http.Handler, user string) int {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Test-User", user)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func TestSignedInRequestsUseTheUserBucket(t *testing.T) {
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}:   {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
		{Name: ratelimiter.Requests, Scope: ratelimiter.User}: {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	limiter := ratelimiter.New(rules, nil, zap.NewNop().Sugar())
	h := RateLimit(limiter, testUser, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	first, second := uuid.NewString(), uuid.NewString()
	for _, who := range []string{first, second, ""} {
		if got := statusFor(h, who); got != http.StatusOK {
			t.Fatalf("first request of %q = %d, want 200", who, got)
		}
	}
	for _, who := range []string{first, second, ""} {
		if got := statusFor(h, who); got != http.StatusTooManyRequests {
			t.Errorf("second request of %q = %d, want 429", who, got)
		}
	}
}

func TestProtectedRoutesCountByUserWhenSignedIn(t *testing.T) {
	limiter := ratelimiter.New(ratelimiter.Settings{}, nil, zap.NewNop().Sugar())
	h := RateLimit(limiter, testUser, func(*http.Request) bool { return true })(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	drain := func(who string) {
		t.Helper()
		for range 2 * ratelimiter.ProtectedRule.Limit {
			if statusFor(h, who) == http.StatusTooManyRequests {
				return
			}
		}
		t.Fatalf("%q was never refused", who)
	}

	drain(uuid.NewString())
	for _, who := range []string{uuid.NewString(), ""} {
		if got := statusFor(h, who); got != http.StatusOK {
			t.Errorf("%q beside a drained user = %d, want 200", who, got)
		}
	}
	drain("")
	if got := statusFor(h, uuid.NewString()); got != http.StatusOK {
		t.Errorf("a user beside a drained IP = %d, want 200", got)
	}
}

func TestClientKey(t *testing.T) {
	for addr, want := range map[string]string{
		"203.0.113.7":          "203.0.113.7",
		"::ffff:203.0.113.7":   "203.0.113.7",
		"2001:db8:1:2:aaaa::1": "2001:db8:1:2::/64",
		"2001:db8:1:2:bbbb::9": "2001:db8:1:2::/64",
		"2001:db8:1:3::1":      "2001:db8:1:3::/64",
		"fe80::1%eth0":         "fe80::/64",
		"not-an-ip":            "not-an-ip",
	} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = net.JoinHostPort(addr, "1234")
		if got := ClientKey(req); got != want {
			t.Errorf("ClientKey(%q) = %q, want %q", addr, got, want)
		}
	}
}

func TestSetRateLimitHeaders(t *testing.T) {
	h := http.Header{}
	SetRateLimitHeaders(h, nil)
	if len(h) != 0 {
		t.Fatalf("headers without a policy = %v", h)
	}
	SetRateLimitHeaders(h, &ratelimiter.PolicyState{
		ID:        ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.User},
		Limit:     30,
		Window:    time.Hour,
		Remaining: 7,
		Reset:     2*time.Second + time.Millisecond,
	})
	if got, want := h.Get("RateLimit-Policy"), `"join_total_user";q=30;w=3600`; got != want {
		t.Errorf("RateLimit-Policy = %s, want %s", got, want)
	}
	if got, want := h.Get("RateLimit"), `"join_total_user";r=7;t=3`; got != want {
		t.Errorf("RateLimit = %s, want %s", got, want)
	}
}

func TestRateLimitDoesNothingWithoutALimiter(t *testing.T) {
	served := 0
	user := func(*http.Request) (uuid.UUID, bool) {
		t.Error("the access token was checked with rate limiting off")
		return uuid.Nil, false
	}
	h := RateLimit(nil, user, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))
	if got := statusFor(h, ""); got != http.StatusOK || served != 1 {
		t.Fatalf("status = %d, served = %d", got, served)
	}
}
