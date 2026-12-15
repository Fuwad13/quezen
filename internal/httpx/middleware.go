package httpx

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"math"
	"net"
	"net/http"
	"net/netip"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

func RateLimiterMiddleware(rl ratelimiter.RateLimiter, logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return RateLimitBy(rl, logger, RemoteClientIP)
}

func RateLimitBy(rl ratelimiter.RateLimiter, logger *zap.SugaredLogger, key func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if rl == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			allow, retryAfter, err := rl.Allow(r.Context(), key(r))
			if err != nil {
				logger.Warnw("rate limiter failed, allowing request",
					"error", err,
					"request_id", middleware.GetReqID(r.Context()),
				)
			}
			if !allow {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
				_ = WriteProblem(w, r, http.StatusTooManyRequests, "rate_limited", "Too many requests")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func Timeout(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()

			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r.WithContext(ctx))
			if ww.Status() == 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				_ = WriteTimeout(ww, r)
			}
		})
	}
}

func WriteTimeout(w http.ResponseWriter, r *http.Request) error {
	return WriteProblem(w, r, http.StatusServiceUnavailable, "timeout", "Request timed out")
}

func Recoverer(logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				logger.Errorw("panic",
					"panic", rec,
					"stack", string(debug.Stack()),
					"request_id", middleware.GetReqID(r.Context()),
				)
				if ww.Status() == 0 && r.Header.Get("Connection") != "Upgrade" {
					_ = WriteProblem(ww, r, http.StatusInternalServerError, "internal_error", "Internal server error")
				}
			}()
			next.ServeHTTP(ww, r)
		})
	}
}

func RequestLogger(logger *zap.SugaredLogger, redact ...string) func(http.Handler) http.Handler {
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
					"path", logPath(r, redact),
					"status", status,
					"bytes", ww.BytesWritten(),
					"duration", time.Since(start),
					"request_id", middleware.GetReqID(r.Context()),
					"remote_ip", RemoteClientIP(r),
				)
			}()

			next.ServeHTTP(ww, r)
		})
	}
}

func logPath(r *http.Request, redact []string) string {
	for _, prefix := range redact {
		if !strings.HasPrefix(r.URL.Path, prefix) {
			continue
		}
		if rc := chi.RouteContext(r.Context()); rc != nil {
			if pattern := rc.RoutePattern(); strings.HasPrefix(pattern, prefix) {
				return pattern
			}
		}
		return prefix + "{redacted}"
	}
	return r.URL.Path
}

const ProxySecretHeader = "X-Proxy-Secret"

type proxiedClientIPKey struct{}

func ClientIP(trustedProxies, proxySecrets []string) func(http.Handler) http.Handler {
	base := middleware.ClientIPFromRemoteAddr
	if len(trustedProxies) > 0 {
		base = middleware.ClientIPFromXFF(trustedProxies...)
	}
	digests := make([][sha256.Size]byte, 0, len(proxySecrets))
	for _, s := range proxySecrets {
		digests = append(digests, sha256.Sum256([]byte(s)))
	}
	return func(next http.Handler) http.Handler {
		inner := base(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			secret := r.Header.Get(ProxySecretHeader)
			r.Header.Del(ProxySecretHeader)
			if secret != "" && matchesSecret(digests, secret) {
				if ip, ok := leftmostForwardedFor(r); ok {
					r = r.WithContext(context.WithValue(r.Context(), proxiedClientIPKey{}, ip.String()))
				}
			}
			inner.ServeHTTP(w, r)
		})
	}
}

func matchesSecret(digests [][sha256.Size]byte, secret string) bool {
	got := sha256.Sum256([]byte(secret))
	match := 0
	for _, d := range digests {
		match |= subtle.ConstantTimeCompare(got[:], d[:])
	}
	return match == 1
}

func leftmostForwardedFor(r *http.Request) (netip.Addr, bool) {
	first, _, _ := strings.Cut(r.Header.Get("X-Forwarded-For"), ",")
	ip, err := netip.ParseAddr(strings.TrimSpace(first))
	if err != nil {
		return netip.Addr{}, false
	}
	return ip.Unmap().WithZone(""), true
}

func NoStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func RemoteClientIP(r *http.Request) string {
	if ip, ok := r.Context().Value(proxiedClientIPKey{}).(string); ok {
		return ip
	}
	if ip := middleware.GetClientIP(r.Context()); ip != "" {
		return ip
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}
