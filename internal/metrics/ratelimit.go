package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	rateLimitRefusals = newRateLimitRefusals([][2]string{
		{"requests", "ip"},
		{"requests", "user"},
		{"requests_protected", "ip"},
		{"requests_protected", "user"},
		{"join_queue", "ip"},
		{"join_queue", "user"},
		{"join_total", "ip"},
		{"join_total", "user"},
		{"sign_up", "ip"},
		{"streams", "ip"},
		{"streams", "user"},
	}, "blocked", "would_block")

	rateLimitRedisErrors = promauto.With(registry).NewCounter(prometheus.CounterOpts{
		Name: "rate_limit_redis_errors_total",
		Help: "Rate limit checks that failed in Redis or took too long.",
	})

	rateLimitFallbackActive = promauto.With(registry).NewGauge(prometheus.GaugeOpts{
		Name: "rate_limit_fallback_active",
		Help: "Whether rate limits are counted in memory because Redis failed.",
	})
)

func newRateLimitRefusals(rules [][2]string, outcomes ...string) *prometheus.CounterVec {
	c := promauto.With(registry).NewCounterVec(prometheus.CounterOpts{
		Name: "rate_limit_refusals_total",
		Help: "Times a rate limit refused a request, or would have if it were enforced.",
	}, []string{"limit", "scope", "outcome"})
	for _, rule := range rules {
		for _, outcome := range outcomes {
			c.WithLabelValues(rule[0], rule[1], outcome)
		}
	}
	return c
}

func RateLimitRefused(limit, scope, outcome string) {
	rateLimitRefusals.WithLabelValues(limit, scope, outcome).Inc()
}

func RateLimitStoreFailed() {
	rateLimitRedisErrors.Inc()
}

func SetRateLimitFallback(active bool) {
	if active {
		rateLimitFallbackActive.Set(1)
		return
	}
	rateLimitFallbackActive.Set(0)
}
