package ticket

import (
	"testing"
	"time"
)

func TestServiceInterval(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	at := func(min float64) time.Time { return now.Add(time.Duration(min * float64(time.Minute))) }
	call := func(min float64) estimatorEvent { return estimatorEvent{Type: eventCalled, At: at(min)} }
	pause := func(min float64) estimatorEvent { return estimatorEvent{Type: eventPaused, At: at(min)} }
	resume := func(min float64) estimatorEvent { return estimatorEvent{Type: eventResumed, At: at(min)} }

	tests := []struct {
		name        string
		events      []estimatorEvent
		want        time.Duration
		fromHistory bool
	}{
		{"no events uses default", nil, 5 * time.Minute, false},
		{"two gaps uses default", []estimatorEvent{call(-30), call(-28), call(-26)}, 5 * time.Minute, false},
		{"three gaps averages", []estimatorEvent{call(-30), call(-28), call(-25), call(-24)}, 2 * time.Minute, true},
		{
			"keeps the last ten gaps",
			[]estimatorEvent{
				call(-59), call(-39),
				call(-30), call(-29), call(-28), call(-27), call(-26), call(-25), call(-24), call(-23), call(-22), call(-21), call(-20),
			},
			time.Minute, true,
		},
		{
			"subtracts a pause inside a gap",
			[]estimatorEvent{call(-40), call(-38), pause(-37), resume(-27), call(-26), call(-24)},
			2 * time.Minute, true,
		},
		{
			"pause still running at now",
			[]estimatorEvent{call(-40), call(-38), call(-36), call(-34), pause(-33), call(-30)},
			(2*time.Minute + 2*time.Minute + 2*time.Minute + time.Minute) / 4, true,
		},
		{
			"pause that began before the window",
			[]estimatorEvent{call(-50), resume(-45), call(-44), call(-42), call(-40)},
			(time.Minute + 2*time.Minute + 2*time.Minute) / 3, true,
		},
		{
			"pause covering a whole gap",
			[]estimatorEvent{call(-40), pause(-40), call(-39), resume(-38), call(-37), call(-36)},
			(0 + time.Minute + time.Minute) / 3, true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, fromHistory := serviceInterval(tt.events, now, 5)
			if got != tt.want || fromHistory != tt.fromHistory {
				t.Fatalf("serviceInterval() = %v, %v; want %v, %v", got, fromHistory, tt.want, tt.fromHistory)
			}
		})
	}
}

func TestEstimate(t *testing.T) {
	minutes := func(n int32) *int32 { return &n }
	tests := []struct {
		name     string
		paused   bool
		ahead    int32
		interval time.Duration
		want     ewt
	}{
		{"paused wins", true, 3, time.Minute, ewt{Status: ewtPaused}},
		{"nobody ahead", false, 0, time.Minute, ewt{Status: ewtNext}},
		{"whole minutes", false, 3, 2 * time.Minute, ewt{Status: ewtEstimate, Minutes: minutes(6)}},
		{"rounds up", false, 2, 90*time.Second + time.Second, ewt{Status: ewtEstimate, Minutes: minutes(4)}},
		{"at least one minute", false, 1, 0, ewt{Status: ewtEstimate, Minutes: minutes(1)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := estimate(tt.paused, tt.ahead, tt.interval)
			if got.Status != tt.want.Status || (got.Minutes == nil) != (tt.want.Minutes == nil) ||
				(got.Minutes != nil && *got.Minutes != *tt.want.Minutes) {
				t.Fatalf("estimate() = %+v (minutes %v), want %+v (minutes %v)", got, deref(got.Minutes), tt.want, deref(tt.want.Minutes))
			}
		})
	}
}

func deref(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}
