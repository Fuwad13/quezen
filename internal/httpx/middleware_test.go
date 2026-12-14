package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"go.uber.org/zap"
)

func TestRateLimiterMiddlewareRetryAfter(t *testing.T) {
	rl := ratelimiter.NewFixedWindowRateLimiter(t.Context(), 1, time.Minute)
	h := RateLimiterMiddleware(rl, zap.NewNop().Sugar())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	secs, err := strconv.Atoi(rec.Header().Get("Retry-After"))
	if err != nil || secs < 1 || secs > 60 {
		t.Fatalf("Retry-After = %q, want whole seconds in [1, 60]", rec.Header().Get("Retry-After"))
	}
}

func TestRequestLoggerAllowsClearingWriteDeadline(t *testing.T) {
	errc := make(chan error, 1)
	h := RequestLogger(zap.NewNop().Sugar())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		errc <- http.NewResponseController(w).SetWriteDeadline(time.Time{})
	}))

	srv := httptest.NewServer(h)
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if err := <-errc; err != nil {
		t.Fatalf("SetWriteDeadline() error = %v", err)
	}
}

func TestClientIP(t *testing.T) {
	tests := []struct {
		name    string
		trusted []string
		remote  string
		xff     string
		want    string
	}{
		{"no proxies ignores xff", nil, "203.0.113.7:1234", "198.51.100.1", "203.0.113.7"},
		{"trusted proxy uses xff", []string{"10.0.0.0/8"}, "10.1.2.3:1234", "198.51.100.1", "198.51.100.1"},
		{"untrusted peer ignores xff", []string{"10.0.0.0/8"}, "203.0.113.7:1234", "198.51.100.1", "203.0.113.7"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			h := ClientIP(tt.trusted)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = clientIP(r)
			}))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tt.remote
			req.Header.Set("X-Forwarded-For", tt.xff)
			h.ServeHTTP(httptest.NewRecorder(), req)

			if got != tt.want {
				t.Fatalf("client IP = %q, want %q", got, tt.want)
			}
		})
	}
}

type failingLimiter struct{}

func (failingLimiter) Allow(context.Context, string) (bool, time.Duration, error) {
	return true, 0, errors.New("limiter down")
}

func TestRateLimiterMiddlewareFailsOpen(t *testing.T) {
	called := false
	h := RateLimiterMiddleware(failingLimiter{}, zap.NewNop().Sugar())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !called || rec.Code != http.StatusOK {
		t.Fatalf("called = %v, status = %d; want request allowed", called, rec.Code)
	}
}
