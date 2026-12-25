package metrics_test

import (
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

func scrape(t *testing.T) (string, map[string]float64) {
	t.Helper()
	return scrapeHandler(t, metrics.Handler())
}

func scrapeHandler(t *testing.T, h http.Handler) (string, map[string]float64) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	body := rec.Body.String()
	values := map[string]float64{}
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		i := strings.LastIndexByte(line, ' ')
		if strings.HasPrefix(line, "#") || i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("bad metrics line %q: %v", line, err)
		}
		values[line[:i]] = v
	}
	return body, values
}

func serve(h http.Handler, method, path string) {
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
}

func assertIncrease(t *testing.T, before, after map[string]float64, series string, want float64) {
	t.Helper()
	if got := after[series] - before[series]; got != want {
		t.Errorf("%s rose by %v, want %v", series, got, want)
	}
}

func TestHandlerIncludesRuntimeMetrics(t *testing.T) {
	_, values := scrape(t)
	for _, name := range []string{"go_goroutines", "process_start_time_seconds"} {
		if _, ok := values[name]; !ok {
			t.Errorf("metrics lack %s", name)
		}
	}
}

func TestHTTPLabelsRoutesByPattern(t *testing.T) {
	r := chi.NewRouter()
	r.Use(metrics.HTTP)
	r.Get("/tickets/{ticketToken}", func(http.ResponseWriter, *http.Request) {})

	_, before := scrape(t)
	serve(r, http.MethodGet, "/tickets/SECRETTOKEN")
	body, after := scrape(t)

	assertIncrease(t, before, after, `http_requests_total{method="GET",route="/tickets/{ticketToken}",status="200"}`, 1)
	assertIncrease(t, before, after, `http_request_duration_seconds_count{method="GET",route="/tickets/{ticketToken}"}`, 1)
	if strings.Contains(body, "SECRETTOKEN") {
		t.Error("metrics output contains the ticket token")
	}
	for _, le := range []string{"0.01", "0.05", "0.1", "0.3", "0.5", "1", "2.5", "10", "+Inf"} {
		series := `http_request_duration_seconds_bucket{method="GET",route="/tickets/{ticketToken}",le="` + le + `"}`
		if _, ok := after[series]; !ok {
			t.Errorf("metrics lack %s", series)
		}
	}
}

func TestHTTPBoundsUnknownRequests(t *testing.T) {
	r := chi.NewRouter()
	r.Use(metrics.HTTP)
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/known", func(http.ResponseWriter, *http.Request) {})
	})

	random := func() string {
		b := make([]byte, 12)
		for i := range b {
			b[i] = byte('A' + rand.IntN(26))
		}
		return "ZZSCAN" + string(b)
	}

	_, before := scrape(t)
	for i := range 50 {
		prefix := "/"
		if i%2 == 0 {
			prefix = "/api/v1/"
		}
		serve(r, http.MethodGet, prefix+random())
		serve(r, random(), "/api/v1/known")
	}
	body, after := scrape(t)

	assertIncrease(t, before, after, `http_requests_total{method="GET",route="unmatched",status="404"}`, 50)
	assertIncrease(t, before, after, `http_requests_total{method="OTHER",route="unmatched",status="405"}`, 50)
	if strings.Contains(body, "ZZSCAN") {
		t.Error("metrics output contains a random path or method")
	}
}

func TestHTTPLeavesStreamsOutOfDuration(t *testing.T) {
	r := chi.NewRouter()
	r.Use(metrics.HTTP)
	r.Get("/stream", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: x\n\n")
	})

	_, before := scrape(t)
	serve(r, http.MethodGet, "/stream")
	body, after := scrape(t)

	assertIncrease(t, before, after, `http_requests_total{method="GET",route="/stream",status="200"}`, 1)
	if strings.Contains(body, `http_request_duration_seconds_count{method="GET",route="/stream"}`) {
		t.Error("a stream added a duration sample")
	}
}

func TestHTTPCountsPanicsAs500(t *testing.T) {
	r := chi.NewRouter()
	r.Use(metrics.HTTP)
	r.Use(httpx.Recoverer(zap.NewNop().Sugar()))
	r.Get("/panic", func(http.ResponseWriter, *http.Request) { panic("boom") })

	_, before := scrape(t)
	serve(r, http.MethodGet, "/panic")
	_, after := scrape(t)

	assertIncrease(t, before, after, `http_requests_total{method="GET",route="/panic",status="500"}`, 1)
}

func TestHTTPKeepsResponseController(t *testing.T) {
	result := make(chan error, 2)
	srv := httptest.NewServer(metrics.HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		result <- rc.SetWriteDeadline(time.Now().Add(time.Minute))
		result <- rc.Flush()
	})))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	for _, call := range []string{"SetWriteDeadline", "Flush"} {
		if err := <-result; err != nil {
			t.Errorf("%s() error = %v", call, err)
		}
	}
}
