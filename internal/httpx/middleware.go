// Package httpx holds HTTP middleware shared by all routes.
package httpx

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Fuwad13/quezen/internal/jsonx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

// RateLimiterMiddleware limits requests per client IP. A nil limiter allows
// everything.
func RateLimiterMiddleware(rl ratelimiter.RateLimiter, logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if rl == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			allow, retryAfter, err := rl.Allow(r.Context(), clientIP(r))
			if err != nil {
				logger.Warnw("rate limiter failed, allowing request",
					"error", err,
					"request_id", middleware.GetReqID(r.Context()),
				)
			}
			if !allow {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
				_ = jsonx.WriteError(w, http.StatusTooManyRequests, "Too many requests")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequestLogger logs one line per request with its method, path, status,
// size, duration, request ID and client IP.
func RequestLogger(logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			defer func() {
				status := ww.Status()
				if status == 0 {
					status = http.StatusOK
				}
				logger.Infow("request",
					"method", r.Method,
					"path", r.URL.Path,
					"status", status,
					"bytes", ww.BytesWritten(),
					"duration", time.Since(start),
					"request_id", middleware.GetReqID(r.Context()),
					"remote_ip", clientIP(r),
				)
			}()

			next.ServeHTTP(ww, r)
		})
	}
}

func ClientIP(trustedProxies []string) func(http.Handler) http.Handler {
	if len(trustedProxies) == 0 {
		return middleware.ClientIPFromRemoteAddr
	}
	return middleware.ClientIPFromXFF(trustedProxies...)
}

// clientIP prefers the IP set by middleware.ClientIPFromXFF and falls back to
// the host part of the connection's remote address.
func clientIP(r *http.Request) string {
	if ip := middleware.GetClientIP(r.Context()); ip != "" {
		return ip
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}
