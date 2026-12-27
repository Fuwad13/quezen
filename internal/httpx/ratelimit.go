package httpx

import (
	"math"
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
)

type UserFunc func(*http.Request) (uuid.UUID, bool)

func RateLimit(l *ratelimiter.Limiter, user UserFunc, protected func(*http.Request) bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			check := ratelimiter.Check{
				ID:  ratelimiter.ID{Name: ratelimiter.Requests, Scope: ratelimiter.IP},
				Key: RemoteClientIP(r),
			}
			if user != nil {
				if id, ok := user(r); ok {
					check.ID.Scope, check.Key = ratelimiter.User, id.String()
				}
			}
			if protected != nil && protected(r) {
				check.ID.Name, check.Fixed = ratelimiter.RequestsProtected, &ratelimiter.ProtectedRule
			}
			d := l.Allow(r.Context(), check)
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
