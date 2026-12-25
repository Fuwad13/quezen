package metrics_test

import (
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/metrics"
)

func TestWebPushAttemptsStartAtZero(t *testing.T) {
	_, values := scrape(t)
	for _, result := range []string{"sent", "retry", "failed"} {
		series := `notification_attempts_total{channel="web_push",result="` + result + `"}`
		if _, ok := values[series]; !ok {
			t.Errorf("metrics lack %s before an attempt", series)
		}
	}
}

func TestNotificationAttemptCountsByChannelAndResult(t *testing.T) {
	_, before := scrape(t)
	metrics.NotificationAttempt("sms", "retry")
	_, after := scrape(t)
	assertIncrease(t, before, after, `notification_attempts_total{channel="sms",result="retry"}`, 1)
}

func TestObserveNotificationLagRecordsSeconds(t *testing.T) {
	_, before := scrape(t)
	metrics.ObserveNotificationLag("web_push", 7*time.Second)
	_, after := scrape(t)

	assertIncrease(t, before, after, `notification_lag_seconds_count{channel="web_push"}`, 1)
	assertIncrease(t, before, after, `notification_lag_seconds_sum{channel="web_push"}`, 7)
	for le, want := range map[string]float64{"0.5": 0, "1": 0, "2.5": 0, "5": 0, "10": 1, "30": 1, "60": 1, "300": 1, "+Inf": 1} {
		series := `notification_lag_seconds_bucket{channel="web_push",le="` + le + `"}`
		if _, ok := after[series]; !ok {
			t.Errorf("metrics lack %s", series)
		}
		assertIncrease(t, before, after, series, want)
	}
}
