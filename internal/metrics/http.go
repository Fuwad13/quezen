package metrics

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const statusClientLeft = 499

var (
	httpRequests = promauto.With(registry).NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP requests answered.",
	}, []string{"method", "route", "status"})

	httpDuration = promauto.With(registry).NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "Time taken to answer HTTP requests, live streams excluded.",
		Buckets: []float64{0.01, 0.05, 0.1, 0.3, 0.5, 1, 2.5, 10},
	}, []string{"method", "route"})
)

func HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

		defer func() {
			status := ww.Status()
			if status == 0 {
				status = http.StatusOK
			}
			if status == http.StatusInternalServerError && errors.Is(r.Context().Err(), context.Canceled) {
				status = statusClientLeft
			}
			method, route := methodLabel(r.Method), routeLabel(r, status)
			httpRequests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
			if !strings.HasPrefix(ww.Header().Get("Content-Type"), "text/event-stream") {
				httpDuration.WithLabelValues(method, route).Observe(time.Since(start).Seconds())
			}
		}()

		next.ServeHTTP(ww, r)
	})
}

func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	}
	return "OTHER"
}

func routeLabel(r *http.Request, status int) string {
	pattern := chi.RouteContext(r.Context()).RoutePattern()
	if pattern == "" || (status == http.StatusNotFound && strings.HasSuffix(pattern, "/*")) {
		return "unmatched"
	}
	return pattern
}
