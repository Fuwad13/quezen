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
			got := paceOf(tt.events, estimatorNow, 5, tt.open, tt.staffed, time.Time{})
			if got.interval != tt.want || got.measured != tt.measured || got.open != tt.open {
				t.Fatalf("paceOf() = %+v, want interval %v, measured %v, open %d", got, tt.want, tt.measured, tt.open)
			}
		})
	}
}

func TestWaitSinceLastCall(t *testing.T) {
	history := func(last float64, more ...estimatorEvent) []estimatorEvent {
		var events []estimatorEvent
		for i := range 11 {
			events = append(events, call(last-5*float64(10-i)))
		}
		return append(events, more...)
	}
	twoCounters := func(last float64) []estimatorEvent {
		var events []estimatorEvent
		for i := range 12 {
			events = append(events, callAt(int64(1+i%2), last-3*float64(11-i), -10000))
		}
		return events
	}
	tests := []struct {
		name         string
		events       []estimatorEvent
		staffed      int32
		waitingSince float64
		ahead        int32
		want         int32
	}{
		{"one ahead just after a call", history(0), 1, -90, 1, 10},
		{"five ahead just after a call", history(0), 1, -90, 5, 30},
		{"counts down until the next call", history(-3), 1, -90, 5, 27},
		{"the next call is due", history(-5), 1, -90, 5, 25},
		{"starts to grow once late", history(-11), 1, -90, 5, 28},
		{"an hour without calls", history(-60), 1, -90, 5, 50},
		{"idle time before people joined is not late", history(-40), 1, -1, 2, 10},
		{"late only since people wait", history(-60), 1, -20, 2, 13},
		{"a pause stops the countdown", history(-30, pause(-28), resume(-1)), 1, -90, 2, 12},
		{"a pause is not late", history(-60, pause(-50), resume(-30)), 1, -90, 2, 17},
		{"a counter that closed is not late", history(-60, closeCounter(1, -55)), 1, -90, 2, 10},
		{"another counter closing changes nothing", history(-60, closeCounter(2, -55)), 1, -90, 5, 50},
		{"two counters just after a call", twoCounters(0), 2, -90, 2, 9},
		{"two counters are not late within one service", twoCounters(-5), 2, -90, 40, 120},
		{"two counters an hour late", twoCounters(-60), 2, -90, 2, 15},
		{"default just after the first call", []estimatorEvent{call(0)}, 1, -90, 1, 10},
		{"default when late", []estimatorEvent{call(-45)}, 1, -90, 1, 15},
		{"no calls yet", nil, 1, -90, 2, 10},
		{"a call slightly in the future", history(0.5), 1, -90, 1, 10},
		{"almost four hours without calls", history(-230), 1, -300, 2, 51},
		{"over four hours without calls", history(-250), 1, -300, 2, 10},
		{"people who joined long after the last call", history(-900), 1, -30, 2, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := paceOf(tt.events, estimatorNow, 5, tt.staffed, tt.staffed, atMin(tt.waitingSince))
			got := estimate(false, tt.ahead+1, tt.ahead, p)
			if got.Status != ewtEstimate || *got.Minutes != tt.want {
				t.Fatalf("wait = %s %v, want %d minutes (pace %+v)", got.Status, deref(got.Minutes), tt.want, p)
			}
		})
	}
}

func TestEstimate(t *testing.T) {
	minutes := func(n int32) *int32 { return &n }
	each := func(d time.Duration) pace { return pace{expected: d, open: 1} }
	closed := pace{expected: 5 * time.Minute}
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
		{"adds the time until the next call", false, 3, 2, pace{expected: 5 * time.Minute, next: 3 * time.Minute, open: 1}, ewt{Status: ewtEstimate, Minutes: minutes(13)}},
		{"rounds after adding the next call", false, 2, 1, pace{expected: 90 * time.Second, next: 30 * time.Second, open: 1}, ewt{Status: ewtEstimate, Minutes: minutes(2)}},
		{"at the front ignores the next call", false, 1, 0, pace{expected: time.Minute, next: time.Minute, open: 1}, ewt{Status: ewtNext}},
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

func TestEstimateRange(t *testing.T) {
	calls := func(last float64, gaps ...float64) []estimatorEvent {
		at := last
		events := []estimatorEvent{call(at)}
		for i := len(gaps) - 1; i >= 0; i-- {
			at -= gaps[i]
			events = append([]estimatorEvent{call(at)}, events...)
		}
		return events
	}
	steady := []float64{5, 5, 5, 5, 5, 5, 5, 5, 5, 5}
	varied := []float64{1, 9, 1, 9, 1, 9, 1, 9, 1, 9}
	tests := []struct {
		name           string
		events         []estimatorEvent
		staffed        int32
		ahead          int32
		min, mid, high int32
	}{
		{"default pace", nil, 1, 3, 8, 15, 22},
		{"default pace, one ahead", nil, 1, 1, 2, 5, 8},
		{"waiting for the next call widens it", calls(0), 1, 1, 6, 10, 14},
		{"steady pace just after a call", calls(0, steady...), 1, 5, 26, 30, 34},
		{"steady pace when the next call is due", calls(-5, steady...), 1, 5, 21, 25, 29},
		{"varied pace is wider", calls(-9, varied...), 1, 5, 15, 27, 38},
		{"longer lines are wider", calls(-5, steady...), 1, 20, 90, 100, 110},
		{"more counters are narrower", calls(-5, steady...), 2, 10, 22, 25, 28},
		{"three gaps are less certain than ten", calls(-5, 5, 5, 5), 1, 5, 18, 25, 32},
		{"a late call widens it", calls(-60, steady...), 1, 5, 43, 50, 57},
		{"never under a minute", calls(-1, 1, 1, 1), 1, 1, 1, 1, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := estimate(false, tt.ahead+1, tt.ahead, paceOf(tt.events, estimatorNow, 5, tt.staffed, tt.staffed, atMin(-10000)))
			if got.Status != ewtEstimate || num(got.MinMinutes) != tt.min || num(got.Minutes) != tt.mid || num(got.MaxMinutes) != tt.high {
				t.Fatalf("estimate() = %s %d to %d around %d, want %d to %d around %d",
					got.Status, num(got.MinMinutes), num(got.MaxMinutes), num(got.Minutes), tt.min, tt.high, tt.mid)
			}
		})
	}
	open := pace{expected: 5 * time.Minute, open: 1}
	for name, got := range map[string]ewt{
		"paused":          estimate(true, 3, 2, open),
		"next":            estimate(false, 1, 0, open),
		"no open counter": estimate(false, 3, 2, pace{}),
	} {
		if got.Minutes != nil || got.MinMinutes != nil || got.MaxMinutes != nil {
			t.Errorf("%s: %+v has minutes", name, got)
		}
	}
}

func deref(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}
