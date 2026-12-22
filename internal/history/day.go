package history

import (
	"context"
	"fmt"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	stepMinutes = 15
	stepLength  = stepMinutes * time.Minute
	clockLayout = "15:04"
	usualWeeks  = 4
)

func parseDay(date string, today time.Time) (time.Time, error) {
	if date == "" {
		return today, nil
	}
	d, err := time.Parse(dateLayout, date)
	if err != nil {
		return time.Time{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/date", Code: "invalid_format", Message: badDate})
	}
	if d.After(today) {
		return time.Time{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/date", Code: "out_of_range", Message: "must not be after today"})
	}
	return d, nil
}

func (s *Service) Day(ctx context.Context, userID uuid.UUID, queueID int64, date string) (dayDetail, error) {
	var out dayDetail
	err := s.withQueue(ctx, userID, queueID, func(q *repo.Queries, row repo.Queue) error {
		loc, err := time.LoadLocation(row.TimeZone)
		if err != nil {
			return fmt.Errorf("load time zone: %w", err)
		}
		now := s.now()
		today := dateOf(now, loc)
		day, err := parseDay(date, today)
		if err != nil {
			return err
		}
		usual, err := usualDays(ctx, q, row, day, loc)
		if err != nil {
			return err
		}
		out = dayDetail{Date: day.Format(dateLayout), TimeZone: row.TimeZone, StepMinutes: stepMinutes, UsualDays: int32(len(usual)), Steps: []dayStep{}}
		rng := newRange(day, day, loc)
		joins, err := q.HistoryStepJoins(ctx, repo.HistoryStepJoinsParams{QueueID: row.ID, FromAt: rng.fromAt, ToAt: rng.toAt})
		if err != nil {
			return fmt.Errorf("history step joins: %w", err)
		}
		if len(joins) == 0 {
			return nil
		}
		ends, err := q.HistoryStepEnds(ctx, repo.HistoryStepEndsParams{QueueID: row.ID, FromAt: &rng.fromAt, ToAt: &rng.toAt})
		if err != nil {
			return fmt.Errorf("history step ends: %w", err)
		}
		callsFrom := newRange(day.AddDate(0, 0, -7*usualWeeks), day, loc).fromAt
		calls, err := q.HistoryStepCalls(ctx, repo.HistoryStepCallsParams{
			QueueID:  row.ID,
			FromAt:   &callsFrom,
			ToAt:     &rng.toAt,
			TimeZone: row.TimeZone,
			Days:     append(usual, pgtype.Date{Time: day, Valid: true}),
		})
		if err != nil {
			return fmt.Errorf("history step calls: %w", err)
		}
		var until time.Time
		if day.Equal(today) {
			until = now
		}
		out.Steps = stepsOf(rng.fromAt, until, loc, joins, ends, calls)
		return nil
	})
	return out, err
}

func usualDays(ctx context.Context, q *repo.Queries, row repo.Queue, day time.Time, loc *time.Location) ([]pgtype.Date, error) {
	rng := newRange(day.AddDate(0, 0, -7*usualWeeks), day.AddDate(0, 0, -7), loc)
	joins, err := q.HistoryJoins(ctx, repo.HistoryJoinsParams{TimeZone: row.TimeZone, QueueID: row.ID, FromAt: rng.fromAt, ToAt: rng.toAt})
	if err != nil {
		return nil, fmt.Errorf("history joins: %w", err)
	}
	var days []pgtype.Date
	for _, j := range joins {
		if j.Day.Time.Weekday() == day.Weekday() {
			days = append(days, j.Day)
		}
	}
	return days, nil
}

type waitTally struct {
	calls int32
	total float64
}

func (t waitTally) average() *int32 {
	if t.calls == 0 {
		return nil
	}
	return seconds(t.total / float64(t.calls))
}

func stepsOf(dayStart, until time.Time, loc *time.Location, joins []repo.HistoryStepJoinsRow, ends []repo.HistoryStepEndsRow, calls []repo.HistoryStepCallsRow) []dayStep {
	last := until
	extend := func(t time.Time) {
		if t.After(last) {
			last = t
		}
	}
	first := joins[0].Step
	joined := map[int64]int32{}
	for _, j := range joins {
		if j.Step.Before(first) {
			first = j.Step
		}
		extend(j.Step)
		joined[j.Step.Unix()] = j.Tickets
	}
	ended := map[int64]repo.HistoryStepEndsRow{}
	for _, e := range ends {
		extend(e.Step)
		ended[e.Step.Unix()] = e
	}
	waits := map[int64]waitTally{}
	usual := map[string]waitTally{}
	for _, c := range calls {
		if c.Step.Before(dayStart) {
			clock := c.Step.In(loc).Format(clockLayout)
			t := usual[clock]
			usual[clock] = waitTally{calls: t.calls + c.Calls, total: t.total + c.WaitTotal}
			continue
		}
		extend(c.Step)
		extend(c.LastAt)
		waits[c.Step.Unix()] = waitTally{calls: c.Calls, total: c.WaitTotal}
	}
	var steps []dayStep
	for at := first.UTC(); !at.After(last); at = at.Add(stepLength) {
		key := at.Unix()
		steps = append(steps, dayStep{
			Start:               at,
			Joined:              joined[key],
			Served:              ended[key].Served,
			LeftUncalled:        ended[key].LeftUncalled,
			AvgWaitSeconds:      waits[key].average(),
			UsualAvgWaitSeconds: usual[at.In(loc).Format(clockLayout)].average(),
		})
	}
	return steps
}
