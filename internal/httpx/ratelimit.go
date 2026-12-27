package httpx

import (
	"math"
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
)

func RateLimit(l *ratelimiter.Limiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d := l.Allow(r.Context(), ratelimiter.Check{
				ID:  ratelimiter.ID{Name: ratelimiter.Requests, Scope: ratelimiter.IP},
				Key: RemoteClientIP(r),
			})
			if !d.Allowed {
				WriteRateLimited(w, r, d)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func WriteRateLimited(w http.ResponseWriter, r *http.Request, d ratelimiter.Decision) {
	w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(d.RetryAfter.Seconds())))))
	_ = WriteProblem(w, r, http.StatusTooManyRequests, "rate_limited", "Too many requests")
}
