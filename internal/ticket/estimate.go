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

	estimatorWindow = time.Hour
	estimatorGaps   = 10
	estimatorMinGap = 3
)

const (
	eventCalled  = "ticket_called"
	eventPaused  = "queue_paused"
	eventResumed = "queue_resumed"
)

type estimatorEvent struct {
	Type string
	At   time.Time
}

type pauseSpan struct {
	from, to time.Time
}

func serviceInterval(events []estimatorEvent, now time.Time, defaultMin int32) (time.Duration, bool) {
	var calls []time.Time
	var pauses []pauseSpan
	var pausedAt *time.Time
	seenPauseEvent := false
	for _, e := range events {
		switch e.Type {
		case eventCalled:
			calls = append(calls, e.At)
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
				pauses = append(pauses, pauseSpan{now.Add(-estimatorWindow), e.At})
			}
			seenPauseEvent = true
		}
	}
	if pausedAt != nil {
		pauses = append(pauses, pauseSpan{*pausedAt, now})
	}

	var gaps []time.Duration
	for i := 1; i < len(calls); i++ {
		gap := calls[i].Sub(calls[i-1])
		for _, p := range pauses {
			gap -= overlap(calls[i-1], calls[i], p.from, p.to)
		}
		gaps = append(gaps, max(gap, 0))
	}
	if len(gaps) > estimatorGaps {
		gaps = gaps[len(gaps)-estimatorGaps:]
	}
	if len(gaps) < estimatorMinGap {
		return time.Duration(defaultMin) * time.Minute, false
	}
	var total time.Duration
	for _, g := range gaps {
		total += g
	}
	return total / time.Duration(len(gaps)), true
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

func estimate(paused bool, ahead int32, interval time.Duration) ewt {
	switch {
	case paused:
		return ewt{Status: ewtPaused}
	case ahead <= 0:
		return ewt{Status: ewtNext}
	}
	minutes := int32(math.Ceil((time.Duration(ahead) * interval).Minutes()))
	minutes = max(minutes, 1)
	return ewt{Status: ewtEstimate, Minutes: &minutes}
}
