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
	estimatorSpread  = 0.5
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
	expected time.Duration
	next     time.Duration
	spread   float64
	weight   int
	measured bool
	open     int32
}

func paceOf(events []estimatorEvent, now time.Time, defaultMin, open, staffed int32, waitingSince time.Time) pace {
	pauses := pauseSpans(events, now)
	gaps, lastCall := serviceGaps(events, pauses)
	service, spread, weight, measured := time.Duration(defaultMin)*time.Minute, estimatorSpread, estimatorMinGaps, false
	if len(gaps) >= estimatorMinGaps {
		service, weight, measured = mean(gaps), len(gaps), true
		spread = spreadOf(gaps, service)
	}
	counters := time.Duration(max(staffed, 1))
	p := pace{interval: service / counters, spread: spread, weight: weight, measured: measured, open: open}
	p.expected = p.interval
	if lastCall.IsZero() {
		return p
	}
	sinceCall := workingTime(lastCall, now, pauses)
	p.next = max(p.interval-sinceCall, 0)
	late := sinceCall
	if waitingSince.After(lastCall) {
		late = workingTime(waitingSince, now, pauses)
	}
	if late > service && sinceCall <= estimatorMaxGap {
		w := time.Duration(weight)
		p.expected = (service*w + late*counters) / (w + counters) / counters
	}
	return p
}

func serviceGaps(events []estimatorEvent, pauses []pauseSpan) ([]time.Duration, time.Time) {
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
				if gap := workingTime(from, e.At, pauses); gap <= estimatorMaxGap {
					gaps = append(gaps, gap)
				}
			}
			last[e.Counter] = e.At
			previous = e.At
		}
	}
	var lastCall time.Time
	for _, at := range last {
		if at.After(lastCall) {
			lastCall = at
		}
	}
	return gaps[max(len(gaps)-estimatorGaps, 0):], lastCall
}

func workingTime(from, to time.Time, pauses []pauseSpan) time.Duration {
	worked := to.Sub(from)
	for _, p := range pauses {
		worked -= overlap(from, to, p.from, p.to)
	}
	return max(worked, 0)
}

func mean(gaps []time.Duration) time.Duration {
	var total time.Duration
	for _, g := range gaps {
		total += g
	}
	return total / time.Duration(len(gaps))
}

func spreadOf(gaps []time.Duration, service time.Duration) float64 {
	if service <= 0 {
		return estimatorSpread
	}
	total := estimatorMinGaps * estimatorSpread * estimatorSpread
	for _, g := range gaps {
		off := float64(g-service) / float64(service)
		total += off * off
	}
	return math.Sqrt(total / float64(len(gaps)+estimatorMinGaps))
}

func (p pace) deviation(ahead int32) time.Duration {
	if p.expected <= 0 || p.weight == 0 {
		return 0
	}
	people := float64(ahead)
	services := people + float64(p.next)/float64(p.expected) + people*people/float64(p.weight)
	return time.Duration(float64(p.expected) * p.spread * math.Sqrt(services))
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
	wait := time.Duration(ahead)*p.expected + p.next
	off := p.deviation(ahead)
	return ewt{
		Status:     ewtEstimate,
		Minutes:    atLeastOne(math.Ceil(wait.Minutes())),
		MinMinutes: atLeastOne(math.Floor((wait - off).Minutes())),
		MaxMinutes: atLeastOne(math.Ceil((wait + off).Minutes())),
	}
}

func atLeastOne(minutes float64) *int32 {
	n := max(int32(minutes), 1)
	return &n
}
