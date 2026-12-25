package metrics_test

import (
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/metrics"
)

func TestStreamOpenedCountsAStreamOnce(t *testing.T) {
	const series = `live_connections{stream="ticket"}`
	_, before := scrape(t)
	for _, stream := range []string{"public", "ticket", "my_ticket", "dashboard"} {
		if _, ok := before[`live_connections{stream="`+stream+`"}`]; !ok {
			t.Errorf("metrics lack live_connections for %s before a stream opens", stream)
		}
	}

	first, second := metrics.StreamOpened("ticket"), metrics.StreamOpened("ticket")
	_, open := scrape(t)
	assertIncrease(t, before, open, series, 2)
	first()
	first()
	_, after := scrape(t)
	assertIncrease(t, before, after, series, 1)
	second()
	_, after = scrape(t)
	assertIncrease(t, before, after, series, 0)
}

func TestObserveFanoutRecordsSeconds(t *testing.T) {
	_, before := scrape(t)
	metrics.ObserveFanout(300 * time.Millisecond)
	_, after := scrape(t)

	assertIncrease(t, before, after, "live_fanout_latency_seconds_count", 1)
	for le, want := range map[string]float64{"0.05": 0, "0.1": 0, "0.25": 0, "0.5": 1, "1": 1, "2": 1, "5": 1, "+Inf": 1} {
		series := `live_fanout_latency_seconds_bucket{le="` + le + `"}`
		if _, ok := after[series]; !ok {
			t.Errorf("metrics lack %s", series)
		}
		assertIncrease(t, before, after, series, want)
	}
}
