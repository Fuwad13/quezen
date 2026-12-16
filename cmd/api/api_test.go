package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/meta"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"go.uber.org/zap"
)

func TestRequestTimeoutBelowWriteTimeout(t *testing.T) {
	if requestTimeout >= writeTimeout {
		t.Fatalf("requestTimeout %v must be below writeTimeout %v", requestTimeout, writeTimeout)
	}
}

func TestRateLimitedResponseKeepsCORSHeaders(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, ratelimiter.NewFixedWindowRateLimiter(t.Context(), 1, time.Minute))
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
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, ratelimiter.NewFixedWindowRateLimiter(t.Context(), 1, time.Minute))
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
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, ratelimiter.NewFixedWindowRateLimiter(t.Context(), 2, time.Minute))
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
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, meta.NewHandler("1.2.3", ""), nil, nil, nil, nil, ratelimiter.NewFixedWindowRateLimiter(t.Context(), 1, time.Minute))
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
