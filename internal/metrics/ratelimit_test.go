package metrics_test

import (
	"testing"

	"github.com/Fuwad13/quezen/internal/metrics"
)

func refusalSeries(limit, scope, outcome string) string {
	return `rate_limit_refusals_total{limit="` + limit + `",outcome="` + outcome + `",scope="` + scope + `"}`
}

func TestRateLimitSeriesStartAtZero(t *testing.T) {
	_, values := scrape(t)
	for _, rule := range [][2]string{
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
	} {
		for _, outcome := range []string{"blocked", "would_block"} {
			series := refusalSeries(rule[0], rule[1], outcome)
			if _, ok := values[series]; !ok {
				t.Errorf("metrics lack %s before a refusal", series)
			}
		}
	}
	for _, series := range []string{"rate_limit_redis_errors_total", "rate_limit_fallback_active"} {
		if _, ok := values[series]; !ok {
			t.Errorf("metrics lack %s before a failure", series)
		}
	}
}

func TestRateLimitRefusedCountsByLimitScopeAndOutcome(t *testing.T) {
	_, before := scrape(t)
	metrics.RateLimitRefused("join_queue", "user", "would_block")
	_, after := scrape(t)

	assertIncrease(t, before, after, refusalSeries("join_queue", "user", "would_block"), 1)
	assertIncrease(t, before, after, refusalSeries("join_queue", "user", "blocked"), 0)
	assertIncrease(t, before, after, refusalSeries("join_queue", "ip", "would_block"), 0)
}

func TestRateLimitStoreFailedCounts(t *testing.T) {
	_, before := scrape(t)
	metrics.RateLimitStoreFailed()
	_, after := scrape(t)

	assertIncrease(t, before, after, "rate_limit_redis_errors_total", 1)
}

func TestSetRateLimitFallback(t *testing.T) {
	t.Cleanup(func() { metrics.SetRateLimitFallback(false) })
	for _, state := range []struct {
		active bool
		want   float64
	}{{true, 1}, {false, 0}} {
		metrics.SetRateLimitFallback(state.active)
		if _, values := scrape(t); values["rate_limit_fallback_active"] != state.want {
			t.Errorf("rate_limit_fallback_active = %v, want %v", values["rate_limit_fallback_active"], state.want)
		}
	}
}
