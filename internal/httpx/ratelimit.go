package httpx

import (
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
)

type UserFunc func(*http.Request) (uuid.UUID, bool)

func RateLimit(l *ratelimiter.Limiter, user UserFunc, protected func(*http.Request) bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if l == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scope, key := clientOf(r, user)
			check := ratelimiter.Check{ID: ratelimiter.ID{Name: ratelimiter.Requests, Scope: scope}, Key: key}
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

func LimitStreams(l *ratelimiter.Limiter, user UserFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if l == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scope, key := clientOf(r, user)
			release, d := l.HoldStream(r.Context(), scope, key)
			defer release()
			if !d.Allowed {
				WriteRateLimited(w, r, d)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func clientOf(r *http.Request, user UserFunc) (ratelimiter.Scope, string) {
	if user != nil {
		if id, ok := user(r); ok {
			return ratelimiter.User, id.String()
		}
	}
	return ratelimiter.IP, ClientKey(r)
}

func ClientKey(r *http.Request) string {
	raw := RemoteClientIP(r)
	ip, err := netip.ParseAddr(raw)
	if err != nil {
		return raw
	}
	ip = ip.Unmap().WithZone("")
	if ip.Is4() {
		return ip.String()
	}
	return netip.PrefixFrom(ip, 64).Masked().String()
}

func SetRateLimitHeaders(h http.Header, p *ratelimiter.PolicyState) {
	if p == nil {
		return
	}
	policy := `"` + string(p.ID.Name) + "_" + string(p.ID.Scope) + `"`
	h.Set("RateLimit-Policy", policy+";q="+strconv.Itoa(p.Limit)+";w="+strconv.Itoa(wholeSeconds(p.Window)))
	h.Set("RateLimit", policy+";r="+strconv.Itoa(p.Remaining)+";t="+strconv.Itoa(wholeSeconds(p.Reset)))
}

func wholeSeconds(d time.Duration) int {
	return int(math.Ceil(d.Seconds()))
}

func WriteRateLimited(w http.ResponseWriter, r *http.Request, d ratelimiter.Decision) {
	w.Header().Set("Retry-After", strconv.Itoa(max(1, wholeSeconds(d.RetryAfter))))
	_ = WriteProblem(w, r, http.StatusTooManyRequests, "rate_limited", "Too many requests")
}
