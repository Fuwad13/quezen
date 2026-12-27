package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"go.uber.org/zap"
)

func TestRateLimitRefuses(t *testing.T) {
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	limiter := ratelimiter.New(t.Context(), rules, nil, zap.NewNop().Sugar())
	served := 0
	h := RateLimit(limiter)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))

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
