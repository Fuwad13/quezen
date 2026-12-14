package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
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
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, ratelimiter.NewFixedWindowRateLimiter(1, time.Minute))
	app.mount()

	var rec *httptest.ResponseRecorder
	for range 2 {
		req := httptest.NewRequest(http.MethodGet, "/v1/swagger/doc.json", nil)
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
