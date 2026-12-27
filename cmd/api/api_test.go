package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/admin"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/meta"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

func TestRequestTimeoutBelowWriteTimeout(t *testing.T) {
	if requestTimeout >= writeTimeout {
		t.Fatalf("requestTimeout %v must be below writeTimeout %v", requestTimeout, writeTimeout)
	}
}

func limitRequests(t *testing.T, limit int) *ratelimiter.Limiter {
	t.Helper()
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: limit, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	return ratelimiter.New(rules, nil, zap.NewNop().Sugar())
}

func TestRateLimitedResponseKeepsCORSHeaders(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	var rec *httptest.ResponseRecorder
	for range 2 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/docs/doc.json", nil)
		req.Header.Set("Origin", "http://example.com")
		rec = httptest.NewRecorder()
		app.mux.ServeHTTP(rec, req)
	}

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://example.com" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want http://example.com", got)
	}
}

func TestServeCancelsRequestContextsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	app := &application{
		cfg:    &config.Config{App: config.AppConfig{ShutdownTimeout: 5 * time.Second}},
		logger: zap.NewNop().Sugar(),
		mux: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			<-r.Context().Done()
		}),
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	served := make(chan error, 1)
	go func() { served <- app.serve(ctx, ln) }()

	go func() {
		if resp, err := http.Get("http://" + ln.Addr().String()); err == nil {
			_ = resp.Body.Close()
		}
	}()

	<-started
	cancel()

	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve() did not return after the context was cancelled")
	}
}

func TestHealthIsNotRateLimited(t *testing.T) {
	cfg := &config.Config{}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	for i := range 3 {
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}
}

func TestEveryResponseIsNoStore(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 2))
	app.mount()

	for _, path := range []string{"/api/v1/health", "/api/v1/docs", "/api/v1/docs/doc.json", "/api/v1/nope"} {
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("GET %s (%d) Cache-Control = %q, want no-store", path, rec.Code, got)
		}
		if path == "/api/v1/nope" && rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d", path, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/docs/doc.json", nil))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("rate-limited response = %d, Cache-Control %q", rec.Code, rec.Header().Get("Cache-Control"))
	}
}

func TestMetaMayBeCachedButItsErrorsMayNot(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, meta.NewHandler("1.2.3", "", fakeLimits{}, zap.NewNop().Sugar()), nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/meta", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "public, max-age=300" {
		t.Fatalf("GET /meta = %d, Cache-Control %q", rec.Code, rec.Header().Get("Cache-Control"))
	}

	rec = httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/meta", nil))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("rate-limited GET /meta = %d, Cache-Control %q, Retry-After %q", rec.Code, rec.Header().Get("Cache-Control"), rec.Header().Get("Retry-After"))
	}
}

type fakeLimits struct{}

func (fakeLimits) GetInstanceLimits(context.Context) (repo.GetInstanceLimitsRow, error) {
	return repo.GetInstanceLimitsRow{QueuesPerHost: 10, ActiveTicketsPerQueue: 500}, nil
}

type fakeStreams struct {
	deadline chan bool
}

func (f fakeStreams) Routes(r chi.Router) {
	r.Get("/public/queues/{slug}/stream", func(w http.ResponseWriter, r *http.Request) {
		_, ok := r.Context().Deadline()
		f.deadline <- ok
	})
}

func TestStreamsSitOutsideTheRequestTimeoutButBehindTheRateLimiter(t *testing.T) {
	cfg := &config.Config{}
	pass := func(next http.Handler) http.Handler { return next }
	tickets := ticket.NewHandler(nil, zap.NewNop().Sugar(), nil).WithAuth(pass, pass)
	streams := fakeStreams{deadline: make(chan bool, 1)}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, tickets, nil, nil, nil, nil, nil, streams, limitRequests(t, 1))
	app.mount()

	mux := app.mux.(*chi.Mux)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/public/queues/abc/stream"},
		{http.MethodGet, "/api/v1/public/queues/abc"},
		{http.MethodPost, "/api/v1/public/queues/abc/tickets"},
		{http.MethodGet, "/api/v1/tickets/abc"},
	} {
		if !mux.Match(chi.NewRouteContext(), route.method, route.path) {
			t.Fatalf("%s %s does not resolve", route.method, route.path)
		}
	}

	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/public/queues/abc/stream", nil))
	if hasDeadline := <-streams.deadline; hasDeadline {
		t.Fatal("the stream route runs under the request timeout")
	}
	rec = httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/public/queues/abc/stream", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second open status = %d, want 429", rec.Code)
	}
}

var protectedRequests = []string{
	"GET /me",
	"POST /auth/refresh",
	"GET /auth/google/start",
	"GET /auth/google/callback",
	"GET /auth/handoff",
	"GET /admin/rate-limits",
	"PATCH /admin/rate-limits",
	"GET /admin/users",
	"GET /admin/limits",
}

func limitedApp(t *testing.T, limiter *ratelimiter.Limiter) *application {
	t.Helper()
	logger := zap.NewNop().Sugar()
	origins, err := httpx.NewOrigins("http://example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	signIn := auth.NewHandler(nil, origins, logger)
	tickets := ticket.NewHandler(nil, logger, nil).WithAuth(signIn.OptionalUser, signIn.RequireUser)
	app := newApplication(&config.Config{}, logger, nil, &cache.NoOpCacheClient{}, nil, signIn, nil, tickets, meta.NewHandler("1.2.3", "", fakeLimits{}, logger), nil, nil, nil, nil, nil, limiter)
	app.admin = admin.NewHandler(nil, signIn.RequireUser, logger)
	app.mount()
	return app
}

func status(app *application, request string) int {
	method, path, _ := strings.Cut(request, " ")
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(method, apiBasePath+path, nil))
	return rec.Code
}

func wantNotRefused(t *testing.T, app *application, requests ...string) {
	t.Helper()
	for _, request := range requests {
		if got := status(app, request); got == http.StatusNotFound || got == http.StatusMethodNotAllowed || got == http.StatusTooManyRequests {
			t.Errorf("%s = %d", request, got)
		}
	}
}

func TestProtectedRoutesIgnoreTheRequestLimit(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1))

	wantNotRefused(t, app, protectedRequests...)
	wantNotRefused(t, app, "GET /meta")
	if got := status(app, "GET /meta"); got != http.StatusTooManyRequests {
		t.Fatalf("second GET /meta = %d, want 429", got)
	}
	wantNotRefused(t, app, protectedRequests...)
}

func TestProtectedRoutesHaveTheirOwnLimit(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1000))

	refused := 0
	for i := range 400 {
		if status(app, "GET /me") != http.StatusTooManyRequests {
			continue
		}
		if i < 300 {
			t.Fatalf("request %d was refused", i+1)
		}
		refused++
	}
	if refused == 0 {
		t.Fatal("none of 400 requests was refused")
	}
	wantNotRefused(t, app, "GET /meta")
}

func TestProtectedRoutesAreUnlimitedWithoutALimiter(t *testing.T) {
	app := limitedApp(t, nil)

	for range 400 {
		if got := status(app, "GET /me"); got == http.StatusTooManyRequests {
			t.Fatal("GET /me was refused")
		}
	}
}

func TestOtherMeRoutesAreNotProtected(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1))

	wantNotRefused(t, app, "GET /meta")
	for _, request := range []string{"GET /me/tickets", "PATCH /me", "POST /auth/logout", "POST /auth/logout-all"} {
		if got := status(app, request); got != http.StatusTooManyRequests {
			t.Errorf("%s = %d, want 429", request, got)
		}
	}
}
