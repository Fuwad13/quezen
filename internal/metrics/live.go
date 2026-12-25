package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	liveConnections = newLiveConnections("public", "ticket", "my_ticket", "dashboard")

	liveListenerConnected = promauto.With(registry).NewGauge(prometheus.GaugeOpts{
		Name: "live_listener_connected",
		Help: "Whether the connection that receives queue changes from the database is up.",
	})

	liveFanoutLatency = promauto.With(registry).NewHistogram(prometheus.HistogramOpts{
		Name:    "live_fanout_latency_seconds",
		Help:    "Time from the database's change notice to the view written to a live stream.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5},
	})
)

func newLiveConnections(streams ...string) *prometheus.GaugeVec {
	g := promauto.With(registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: "live_connections",
		Help: "Live streams open now.",
	}, []string{"stream"})
	for _, stream := range streams {
		g.WithLabelValues(stream)
	}
	return g
}

func StreamOpened(stream string) func() {
	open := liveConnections.WithLabelValues(stream)
	open.Inc()
	return sync.OnceFunc(open.Dec)
}

func SetListenerConnected(connected bool) {
	if connected {
		liveListenerConnected.Set(1)
		return
	}
	liveListenerConnected.Set(0)
}

func ObserveFanout(d time.Duration) {
	liveFanoutLatency.Observe(d.Seconds())
}
