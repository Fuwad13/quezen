package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	notificationAttempts = newNotificationAttempts("web_push", "sent", "retry", "failed")

	notificationLag = promauto.With(registry).NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notification_lag_seconds",
		Help:    "Time from when a message was first due to when it was sent, retry delays included.",
		Buckets: []float64{0.5, 1, 2.5, 5, 10, 30, 60, 300},
	}, []string{"channel"})
)

func newNotificationAttempts(channel string, results ...string) *prometheus.CounterVec {
	c := promauto.With(registry).NewCounterVec(prometheus.CounterOpts{
		Name: "notification_attempts_total",
		Help: "Notification attempts whose result was stored.",
	}, []string{"channel", "result"})
	for _, result := range results {
		c.WithLabelValues(channel, result)
	}
	return c
}

func NotificationAttempt(channel, result string) {
	notificationAttempts.WithLabelValues(channel, result).Inc()
}

func ObserveNotificationLag(channel string, d time.Duration) {
	notificationLag.WithLabelValues(channel).Observe(d.Seconds())
}
