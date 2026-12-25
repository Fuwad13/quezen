package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type panicRoutes struct{}

func (panicRoutes) Routes(r chi.Router) {
	r.Get("/metrics-panic", func(http.ResponseWriter, *http.Request) { panic("boom") })
}

func metricsApp(streams router) *application {
	app := newApplication(&config.Config{}, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, streams, nil)
	app.mount()
	return app
}

func publicGet(app *application, path string) int {
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code
}

func seriesValue(t *testing.T, series string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for line := range strings.Lines(rec.Body.String()) {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), series+" "); ok {
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
	}
	return 0
}

func TestMetricsAreNotOnThePublicRouter(t *testing.T) {
	app := metricsApp(nil)
	for _, path := range []string{"/metrics", apiBasePath + "/metrics"} {
		if code := publicGet(app, path); code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, code)
		}
	}
}

func TestPublicRouterCountsRequests(t *testing.T) {
	app := metricsApp(panicRoutes{})
	tests := []struct {
		path   string
		series string
	}{
		{apiBasePath + "/docs", `http_requests_total{method="GET",route="/api/v1/docs",status="301"}`},
		{apiBasePath + "/metrics-panic", `http_requests_total{method="GET",route="/api/v1/metrics-panic",status="500"}`},
	}
	for _, tt := range tests {
		before := seriesValue(t, tt.series)
		publicGet(app, tt.path)
		if got := seriesValue(t, tt.series) - before; got != 1 {
			t.Errorf("%s rose by %v, want 1", tt.series, got)
		}
	}
}

func TestStartMetricsServesOnlyMetrics(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	startMetrics(ctx, "127.0.0.1:0", zap.New(core).Sugar())

	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("logged %d entries, want 1", len(entries))
	}
	addr, _ := entries[0].ContextMap()["addr"].(string)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	for path, want := range map[string]int{"/metrics": http.StatusOK, "/": http.StatusNotFound} {
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
		}
	}

	cancel()

	deadline := time.Now().Add(5 * time.Second)
	for {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			_ = ln.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the metrics port is still open after cancel: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStartMetricsSurvivesATakenPort(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	core, logs := observer.New(zapcore.InfoLevel)

	startMetrics(t.Context(), ln.Addr().String(), zap.New(core).Sugar())

	entries := logs.All()
	if len(entries) != 1 || entries[0].Level != zapcore.ErrorLevel {
		t.Fatalf("logged %+v, want one error", entries)
	}
}
