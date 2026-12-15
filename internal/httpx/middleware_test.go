package httpx

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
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
	if p := decodeProblem(t, rec); p.Code != "rate_limited" || p.Status != http.StatusTooManyRequests {
		t.Fatalf("problem = %+v, want rate_limited 429", p)
	}
}

func TestTimeoutWritesProblemWhenHandlerWroteNothing(t *testing.T) {
	h := Timeout(time.Millisecond)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if p := decodeProblem(t, rec); p.Code != "timeout" {
		t.Fatalf("code = %q, want timeout", p.Code)
	}
}

func TestTimeoutKeepsHandlerResponse(t *testing.T) {
	h := Timeout(time.Millisecond)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		w.WriteHeader(http.StatusTeapot)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusTeapot || rec.Body.Len() != 0 {
		t.Fatalf("status = %d, body = %q, want 418 with no body", rec.Code, rec.Body.String())
	}
}

func TestRecovererWritesProblem(t *testing.T) {
	h := Recoverer(zap.NewNop().Sugar())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if p := decodeProblem(t, rec); p.Code != "internal_error" {
		t.Fatalf("code = %q, want internal_error", p.Code)
	}
}

func TestRecovererKeepsStartedResponse(t *testing.T) {
	h := Recoverer(zap.NewNop().Sugar())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		panic("boom")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusAccepted || rec.Body.Len() != 0 {
		t.Fatalf("status = %d, body = %q, want 202 with no body", rec.Code, rec.Body.String())
	}
}

func TestRecovererRepanicsAbortHandler(t *testing.T) {
	h := Recoverer(zap.NewNop().Sugar())(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))

	defer func() {
		if rec := recover(); rec != http.ErrAbortHandler {
			t.Fatalf("recovered %v, want http.ErrAbortHandler", rec)
		}
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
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

func TestRequestLoggerRedactsPaths(t *testing.T) {
	const secret = "s3cr3tT0k3nVa1ue0000AA"
	core, logs := observer.New(zap.InfoLevel)
	r := chi.NewRouter()
	r.Use(RequestLogger(zap.New(core).Sugar(), "/api/v1/tickets/"))
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/tickets/{ticketToken}", func(http.ResponseWriter, *http.Request) {})
		r.Post("/tickets/{ticketToken}/leave", func(http.ResponseWriter, *http.Request) {})
		r.Get("/queues/{queueId}", func(http.ResponseWriter, *http.Request) {})
	})

	tests := []struct {
		method, path, want string
	}{
		{http.MethodGet, "/api/v1/tickets/" + secret, "/api/v1/tickets/{ticketToken}"},
		{http.MethodPost, "/api/v1/tickets/" + secret + "/leave", "/api/v1/tickets/{ticketToken}/leave"},
		{http.MethodGet, "/api/v1/tickets/" + secret + "/nothing", "/api/v1/tickets/{redacted}"},
		{http.MethodGet, "/api/v1/queues/42", "/api/v1/queues/42"},
		{http.MethodGet, "/api/v1/unknown", "/api/v1/unknown"},
	}
	for _, tt := range tests {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(tt.method, tt.path, nil))
		entries := logs.TakeAll()
		if len(entries) != 1 {
			t.Fatalf("%s %s: %d log entries", tt.method, tt.path, len(entries))
		}
		fields := entries[0].ContextMap()
		if got := fields["path"]; got != tt.want {
			t.Errorf("%s %s: logged path %v, want %s", tt.method, tt.path, got, tt.want)
		}
		if strings.Contains(fmt.Sprint(fields), secret) {
			t.Errorf("%s %s: log entry holds the token: %v", tt.method, tt.path, fields)
		}
	}
}

func TestClientIP(t *testing.T) {
	const current = "current-secret-0123456789abcdef0123"
	const previous = "previous-secret-0123456789abcdef012"
	tests := []struct {
		name    string
		trusted []string
		secrets []string
		remote  string
		secret  string
		xff     string
		want    string
	}{
		{"no proxies ignores xff", nil, nil, "203.0.113.7:1234", "", "198.51.100.1", "203.0.113.7"},
		{"trusted proxy uses xff", []string{"10.0.0.0/8"}, nil, "10.1.2.3:1234", "", "198.51.100.1", "198.51.100.1"},
		{"untrusted peer ignores xff", []string{"10.0.0.0/8"}, nil, "203.0.113.7:1234", "", "198.51.100.1", "203.0.113.7"},
		{"matching secret uses leftmost xff", nil, []string{current}, "76.76.21.9:443", current, "198.51.100.1, 76.76.21.21", "198.51.100.1"},
		{"previous secret still works", nil, []string{current, previous}, "76.76.21.9:443", previous, "198.51.100.1", "198.51.100.1"},
		{"wrong secret ignores xff", nil, []string{current}, "76.76.21.9:443", "guess", "198.51.100.1", "76.76.21.9"},
		{"secret without configured secrets ignores xff", nil, nil, "76.76.21.9:443", current, "198.51.100.1", "76.76.21.9"},
		{"matching secret with bad xff falls back", nil, []string{current}, "76.76.21.9:443", current, "not-an-ip", "76.76.21.9"},
		{"matching secret folds v4-mapped ipv6", nil, []string{current}, "76.76.21.9:443", current, "::ffff:198.51.100.1", "198.51.100.1"},
		{"wrong secret falls back to trusted proxies", []string{"10.0.0.0/8"}, []string{current}, "10.1.2.3:1234", "guess", "198.51.100.1", "198.51.100.1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got, forwardedSecret string
			h := ClientIP(tt.trusted, tt.secrets)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = RemoteClientIP(r)
				forwardedSecret = r.Header.Get(ProxySecretHeader)
			}))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tt.remote
			req.Header.Set("X-Forwarded-For", tt.xff)
			if tt.secret != "" {
				req.Header.Set(ProxySecretHeader, tt.secret)
			}
			h.ServeHTTP(httptest.NewRecorder(), req)

			if got != tt.want {
				t.Fatalf("client IP = %q, want %q", got, tt.want)
			}
			if forwardedSecret != "" {
				t.Fatal("proxy secret header reached the handler")
			}
		})
	}
}

func TestNoStore(t *testing.T) {
	h := NoStore(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/public" {
			w.Header().Set("Cache-Control", "public, max-age=60")
		}
	}))
	for path, want := range map[string]string{"/": "no-store", "/public": "public, max-age=60"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if got := rec.Header().Get("Cache-Control"); got != want {
			t.Errorf("%s Cache-Control = %q, want %q", path, got, want)
		}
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
