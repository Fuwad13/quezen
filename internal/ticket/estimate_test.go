package ticket

import (
	"testing"
	"time"
)

var estimatorNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

func atMin(min float64) time.Time {
	return estimatorNow.Add(time.Duration(min * float64(time.Minute)))
}

func callAt(counter int64, min, joined float64) estimatorEvent {
	return estimatorEvent{Type: eventCalled, At: atMin(min), Counter: counter, JoinedAt: atMin(joined)}
}

func call(min float64) estimatorEvent {
	return callAt(1, min, -10000)
}

func pause(min float64) estimatorEvent {
	return estimatorEvent{Type: eventPaused, At: atMin(min)}
}

func resume(min float64) estimatorEvent {
	return estimatorEvent{Type: eventResumed, At: atMin(min)}
}

func closeCounter(counter int64, min float64) estimatorEvent {
	return estimatorEvent{Type: eventCounterClosed, At: atMin(min), Counter: counter}
}

func TestPace(t *testing.T) {
	steady := func(from, step float64, n int) []estimatorEvent {
		var events []estimatorEvent
		for i := range n {
			events = append(events, call(from+step*float64(i)))
		}
		return events
	}
	tests := []struct {
		name     string
		events   []estimatorEvent
		open     int32
		staffed  int32
		want     time.Duration
		measured bool
	}{
		{"no events uses default", nil, 1, 1, 5 * time.Minute, false},
		{"two gaps uses default", steady(-30, 2, 3), 1, 1, 5 * time.Minute, false},
		{"three gaps averages", []estimatorEvent{call(-30), call(-28), call(-25), call(-24)}, 1, 1, 2 * time.Minute, true},
		{"keeps the last ten gaps", append([]estimatorEvent{call(-59), call(-39)}, steady(-30, 1, 11)...), 1, 1, time.Minute, true},
		{"uses gaps older than an hour", steady(-600, 25, 4), 1, 1, 25 * time.Minute, true},
		{
			"subtracts a pause inside a gap",
			[]estimatorEvent{call(-40), call(-38), pause(-37), resume(-27), call(-26), call(-24)},
			1, 1, 2 * time.Minute, true,
		},
		{
			"pause still running at now",
			[]estimatorEvent{call(-40), call(-38), call(-36), call(-34), pause(-33), call(-30)},
			1, 1, (2*time.Minute + 2*time.Minute + 2*time.Minute + time.Minute) / 4, true,
		},
		{
			"pause that began before the first call read",
			[]estimatorEvent{call(-50), resume(-45), call(-44), call(-42), call(-40)},
			1, 1, (time.Minute + 2*time.Minute + 2*time.Minute) / 3, true,
		},
		{
			"pause covering a whole gap",
			[]estimatorEvent{call(-40), pause(-40), call(-39), resume(-38), call(-37), call(-36)},
			1, 1, (0 + time.Minute + time.Minute) / 3, true,
		},
		{
			"skips a gap in which the line was empty",
			[]estimatorEvent{call(-70), call(-65), call(-60), call(-55), callAt(1, -10, -10), call(-5)},
			1, 1, 5 * time.Minute, true,
		},
		{
			"an empty line breaks the gap of every counter",
			[]estimatorEvent{
				callAt(1, -90, -100), callAt(2, -87, -100), callAt(1, -84, -100), callAt(2, -81, -100), callAt(1, -78, -100),
				callAt(1, -20, -20), callAt(2, -19, -21),
			},
			2, 2, 3 * time.Minute, true,
		},
		{
			"keeps gaps of a short line served by many counters",
			[]estimatorEvent{
				callAt(1, -30, -40), callAt(2, -28, -31), callAt(3, -26, -29), callAt(4, -24, -27), callAt(5, -22, -25),
				callAt(1, -20, -23), callAt(2, -18, -21), callAt(3, -16, -19), callAt(4, -14, -17), callAt(5, -12, -15),
			},
			5, 5, 2 * time.Minute, true,
		},
		{
			"measures each counter apart",
			[]estimatorEvent{
				callAt(1, -30, -99), callAt(2, -29, -99), callAt(1, -24, -99), callAt(2, -23, -99), callAt(1, -18, -99), callAt(2, -17, -99),
			},
			2, 2, 3 * time.Minute, true,
		},
		{
			"skips a gap in which the counter closed",
			[]estimatorEvent{
				callAt(1, -200, -999), callAt(1, -195, -999), callAt(2, -194, -999), closeCounter(1, -193), callAt(2, -189, -999),
				callAt(1, -60, -999), callAt(1, -55, -999),
			},
			1, 1, 5 * time.Minute, true,
		},
		{
			"another counter closing changes nothing",
			[]estimatorEvent{call(-30), call(-25), closeCounter(2, -24), call(-20), call(-15)},
			1, 1, 5 * time.Minute, true,
		},
		{
			"skips a gap longer than any service",
			append(steady(-1000, 5, 4), steady(-30, 5, 4)...),
			1, 1, 5 * time.Minute, true,
		},
		{"opening counters counts at once", steady(-30, 6, 5), 3, 3, 2 * time.Minute, true},
		{"closing counters counts at once", []estimatorEvent{
			callAt(1, -30, -99), callAt(2, -29, -99), callAt(1, -24, -99), callAt(2, -23, -99), callAt(1, -18, -99), closeCounter(2, -17),
		}, 1, 1, 6 * time.Minute, true},
		{"ignores open counters with nobody on them", steady(-30, 6, 5), 3, 1, 6 * time.Minute, true},
		{"default ignores open counters with nobody on them", nil, 3, 1, 5 * time.Minute, false},
		{"default splits without rounding", nil, 4, 4, 75 * time.Second, false},
		{"nobody on any counter counts as one", nil, 2, 0, 5 * time.Minute, false},
		{"no open counter keeps the pace of one", steady(-30, 6, 5), 0, 0, 6 * time.Minute, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := paceOf(tt.events, estimatorNow, 5, tt.open, tt.staffed)
			if want := (pace{interval: tt.want, measured: tt.measured, open: tt.open}); got != want {
				t.Fatalf("paceOf() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestEstimate(t *testing.T) {
	minutes := func(n int32) *int32 { return &n }
	each := func(d time.Duration) pace { return pace{interval: d, open: 1} }
	closed := pace{interval: 5 * time.Minute}
	tests := []struct {
		name    string
		paused  bool
		waiting int32
		ahead   int32
		pace    pace
		want    ewt
	}{
		{"paused wins", true, 3, 3, each(time.Minute), ewt{Status: ewtPaused}},
		{"paused wins over no open counter", true, 3, 3, closed, ewt{Status: ewtPaused}},
		{"nobody waiting", false, 0, 0, each(time.Minute), ewt{Status: ewtNext}},
		{"at the front", false, 1, 0, each(time.Minute), ewt{Status: ewtNext}},
		{"whole minutes", false, 3, 3, each(2 * time.Minute), ewt{Status: ewtEstimate, Minutes: minutes(6)}},
		{"rounds up", false, 2, 2, each(91 * time.Second), ewt{Status: ewtEstimate, Minutes: minutes(4)}},
		{"rounds only the total", false, 20, 20, each(75 * time.Second), ewt{Status: ewtEstimate, Minutes: minutes(25)}},
		{"at least one minute", false, 1, 1, each(0), ewt{Status: ewtEstimate, Minutes: minutes(1)}},
		{"people waiting and no open counter", false, 4, 4, closed, ewt{Status: ewtNone}},
		{"at the front and no open counter", false, 1, 0, closed, ewt{Status: ewtNone}},
		{"nobody waiting and no open counter", false, 0, 0, closed, ewt{Status: ewtNext}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := estimate(tt.paused, tt.waiting, tt.ahead, tt.pace)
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
