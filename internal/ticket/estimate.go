package ticket

import (
	"math"
	"time"
)

const (
	ewtEstimate = "estimate"
	ewtNext     = "next"
	ewtPaused   = "paused"
	ewtNone     = "none"

	estimatorCalls   = 100
	estimatorGaps    = 10
	estimatorMinGaps = 3
	estimatorMaxGap  = 4 * time.Hour
)

const (
	eventCalled        = "ticket_called"
	eventPaused        = "queue_paused"
	eventResumed       = "queue_resumed"
	eventCounterClosed = "counter_closed"
)

type estimatorEvent struct {
	Type     string
	At       time.Time
	Counter  int64
	JoinedAt time.Time
}

type pauseSpan struct {
	from, to time.Time
}

type pace struct {
	interval time.Duration
	measured bool
	open     int32
}

func paceOf(events []estimatorEvent, now time.Time, defaultMin, open, staffed int32) pace {
	service, measured := serviceTime(events, now)
	if !measured {
		service = time.Duration(defaultMin) * time.Minute
	}
	return pace{interval: service / time.Duration(max(staffed, 1)), measured: measured, open: open}
}

func serviceTime(events []estimatorEvent, now time.Time) (time.Duration, bool) {
	pauses := pauseSpans(events, now)
	var gaps []time.Duration
	var previous time.Time
	last := map[int64]time.Time{}
	for _, e := range events {
		switch e.Type {
		case eventCounterClosed:
			delete(last, e.Counter)
		case eventCalled:
			if lineRanDry := e.JoinedAt.After(previous); lineRanDry {
				clear(last)
			}
			if from, ok := last[e.Counter]; ok {
				gap := e.At.Sub(from)
				for _, p := range pauses {
					gap -= overlap(from, e.At, p.from, p.to)
				}
				if gap <= estimatorMaxGap {
					gaps = append(gaps, max(gap, 0))
				}
			}
			last[e.Counter] = e.At
			previous = e.At
		}
	}
	if len(gaps) < estimatorMinGaps {
		return 0, false
	}
	gaps = gaps[max(len(gaps)-estimatorGaps, 0):]
	var total time.Duration
	for _, g := range gaps {
		total += g
	}
	return total / time.Duration(len(gaps)), true
}

func pauseSpans(events []estimatorEvent, now time.Time) []pauseSpan {
	var pauses []pauseSpan
	var pausedAt *time.Time
	seenPauseEvent := false
	for _, e := range events {
		switch e.Type {
		case eventPaused:
			seenPauseEvent = true
			if pausedAt == nil {
				at := e.At
				pausedAt = &at
			}
		case eventResumed:
			if pausedAt != nil {
				pauses = append(pauses, pauseSpan{*pausedAt, e.At})
				pausedAt = nil
			} else if !seenPauseEvent {
				pauses = append(pauses, pauseSpan{events[0].At, e.At})
			}
			seenPauseEvent = true
		}
	}
	if pausedAt != nil {
		pauses = append(pauses, pauseSpan{*pausedAt, now})
	}
	return pauses
}

func overlap(aFrom, aTo, bFrom, bTo time.Time) time.Duration {
	from, to := aFrom, aTo
	if bFrom.After(from) {
		from = bFrom
	}
	if bTo.Before(to) {
		to = bTo
	}
	if !to.After(from) {
		return 0
	}
	return to.Sub(from)
}

func estimate(paused bool, waiting, ahead int32, p pace) ewt {
	switch {
	case paused:
		return ewt{Status: ewtPaused}
	case waiting > 0 && p.open == 0:
		return ewt{Status: ewtNone}
	case ahead <= 0:
		return ewt{Status: ewtNext}
	}
	minutes := int32(math.Ceil((time.Duration(ahead) * p.interval).Minutes()))
	minutes = max(minutes, 1)
	return ewt{Status: ewtEstimate, Minutes: &minutes}
}
