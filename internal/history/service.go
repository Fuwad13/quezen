package history

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	dateLayout      = "2006-01-02"
	maxDays         = 31
	defaultPageSize = 50
	maxPageSize     = 200
	badDate         = "must be a date such as 2026-12-21"
)

var outcomes = []string{"served", "no_show", "left", "removed", "cancelled"}

var errTicketNotFound = &queuecmd.Error{Status: 404, Code: "not_found", Title: "Ticket not found"}

type Service struct {
	pool       *pgxpool.Pool
	now        func() time.Time
	exportPage int32
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool, now: time.Now, exportPage: 500}
}

type Query struct {
	From      string
	To        string
	Outcome   string
	CounterID string
	Limit     int
	Cursor    string
}

type dayRange struct {
	from, to     time.Time
	fromAt, toAt time.Time
	zone         string
}

func (r dayRange) days() []time.Time {
	var out []time.Time
	for d := r.from; !d.After(r.to); d = d.AddDate(0, 0, 1) {
		out = append(out, d)
	}
	return out
}

type filter struct {
	rng       dayRange
	outcome   pgtype.Text
	counterID pgtype.Int8
}

func parseRange(from, to, zone string, now time.Time) (dayRange, error) {
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return dayRange{}, fmt.Errorf("load time zone: %w", err)
	}
	today := dateOf(now, loc)
	var fields []httpx.FieldError
	parse := func(pointer, s string) (time.Time, bool) {
		if s == "" {
			return time.Time{}, false
		}
		d, err := time.Parse(dateLayout, s)
		if err != nil {
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: "invalid_format", Message: badDate})
			return time.Time{}, false
		}
		return d, true
	}
	f, hasFrom := parse("/from", from)
	t, hasTo := parse("/to", to)
	if len(fields) > 0 {
		return dayRange{}, queuecmd.ValidationFailed(fields...)
	}
	switch {
	case !hasFrom && !hasTo:
		f, t = today, today
	case !hasFrom:
		f = t
	case !hasTo:
		t = f
	}
	if t.Before(f) {
		return dayRange{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/to", Code: "out_of_range", Message: "must not be before from"})
	}
	if t.Sub(f) >= maxDays*24*time.Hour {
		return dayRange{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/to", Code: "out_of_range", Message: fmt.Sprintf("the range can be at most %d days", maxDays)})
	}
	return newRange(f, t, loc), nil
}

func newRange(from, to time.Time, loc *time.Location) dayRange {
	start := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, loc)
	end := time.Date(to.Year(), to.Month(), to.Day()+1, 0, 0, 0, 0, loc)
	return dayRange{from: from, to: to, fromAt: start.UTC(), toAt: end.UTC(), zone: loc.String()}
}

func dateOf(t time.Time, loc *time.Location) time.Time {
	local := t.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
}

func (s *Service) parseFilter(row repo.Queue, in Query) (filter, error) {
	rng, err := parseRange(in.From, in.To, row.TimeZone, s.now())
	if err != nil {
		return filter{}, err
	}
	f := filter{rng: rng}
	var fields []httpx.FieldError
	if in.Outcome != "" {
		valid := false
		for _, o := range outcomes {
			valid = valid || o == in.Outcome
		}
		if !valid {
			fields = append(fields, httpx.FieldError{Pointer: "/outcome", Code: "not_allowed", Message: "must be served, no_show, left, removed or cancelled"})
		}
		f.outcome = pgtype.Text{String: in.Outcome, Valid: true}
	}
	if in.CounterID != "" {
		id, err := strconv.ParseInt(in.CounterID, 10, 64)
		if err != nil || id < 1 {
			fields = append(fields, httpx.FieldError{Pointer: "/counter_id", Code: "invalid_format", Message: "must be a counter id"})
		}
		f.counterID = pgtype.Int8{Int64: id, Valid: true}
	}
	if len(fields) > 0 {
		return filter{}, queuecmd.ValidationFailed(fields...)
	}
	return f, nil
}

func (s *Service) withQueue(ctx context.Context, userID uuid.UUID, queueID int64, fn func(q *repo.Queries, row repo.Queue) error) error {
	return postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{UserID: userID, Permission: access.QueueViewHistory, QueueID: queueID})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.QueueViewHistory)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		return fn(q, row)
	})
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64, in Query) (historyPage, error) {
	var page historyPage
	err := s.withQueue(ctx, userID, queueID, func(q *repo.Queries, row repo.Queue) error {
		f, err := s.parseFilter(row, in)
		if err != nil {
			return err
		}
		limit := in.Limit
		if limit == 0 {
			limit = defaultPageSize
		}
		if limit < 1 || limit > maxPageSize {
			return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "out_of_range", Message: "must be between 1 and 200"})
		}
		var before *cursor
		if in.Cursor != "" {
			c, ok := decodeCursor(in.Cursor)
			if !ok {
				return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/cursor", Code: "invalid_format", Message: "is not a cursor from this list"})
			}
			before = &c
		}
		rows, err := listRows(ctx, q, row.ID, f, before, int32(limit+1))
		if err != nil {
			return err
		}
		page = historyPage{From: f.rng.from.Format(dateLayout), To: f.rng.to.Format(dateLayout), TimeZone: row.TimeZone, Items: make([]ticketRow, 0, min(len(rows), limit))}
		format := ticketfmt.New(row.NumberPrefix, row.NumberDigits)
		for i, r := range rows {
			if i == limit {
				next := encodeCursor(cursor{at: *rows[i-1].EndedAt, id: rows[i-1].ID})
				page.NextCursor = &next
				break
			}
			page.Items = append(page.Items, rowOf(repo.GetHistoryTicketRow(r), format))
		}
		return nil
	})
	return page, err
}

func listRows(ctx context.Context, q *repo.Queries, queueID int64, f filter, before *cursor, limit int32) ([]repo.ListHistoryRow, error) {
	params := repo.ListHistoryParams{
		QueueID:   queueID,
		FromAt:    &f.rng.fromAt,
		ToAt:      &f.rng.toAt,
		Outcome:   f.outcome,
		CounterID: f.counterID,
		RowLimit:  limit,
	}
	if before != nil {
		params.BeforeAt = &before.at
		params.BeforeID = pgtype.Int8{Int64: before.id, Valid: true}
	}
	rows, err := q.ListHistory(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list history: %w", err)
	}
	return rows, nil
}

func (s *Service) Ticket(ctx context.Context, userID uuid.UUID, queueID, ticketID int64) (ticketDetail, error) {
	var out ticketDetail
	err := s.withQueue(ctx, userID, queueID, func(q *repo.Queries, row repo.Queue) error {
		t, err := q.GetHistoryTicket(ctx, repo.GetHistoryTicketParams{ID: ticketID, QueueID: row.ID})
		if errors.Is(err, pgx.ErrNoRows) {
			return errTicketNotFound
		}
		if err != nil {
			return fmt.Errorf("get ticket: %w", err)
		}
		events, err := q.ListTicketTimeline(ctx, repo.ListTicketTimelineParams{QueueID: row.ID, TicketID: pgtype.Int8{Int64: t.ID, Valid: true}})
		if err != nil {
			return fmt.Errorf("list timeline: %w", err)
		}
		out = ticketDetail{Ticket: rowOf(t, ticketfmt.New(row.NumberPrefix, row.NumberDigits)), Timeline: make([]step, 0, len(events))}
		for _, e := range events {
			st := step{Version: e.Version, Type: e.Type, At: e.At.UTC(), Actor: actor{Type: e.ActorType}}
			if e.ActorType == "user" && e.ActorUserID != nil {
				st.Actor.UserID = e.ActorUserID
				if e.ActorName.Valid {
					st.Actor.DisplayName = &e.ActorName.String
				}
			}
			if e.CounterID.Valid {
				st.Counter = &Counter{ID: e.CounterID.Int64, Position: e.CounterPosition.Int32, Name: e.CounterName.String}
			}
			out.Timeline = append(out.Timeline, st)
		}
		return nil
	})
	return out, err
}

func (s *Service) Summary(ctx context.Context, userID uuid.UUID, queueID int64, in Query) (summary, error) {
	var out summary
	err := s.withQueue(ctx, userID, queueID, func(q *repo.Queries, row repo.Queue) error {
		rng, err := parseRange(in.From, in.To, row.TimeZone, s.now())
		if err != nil {
			return err
		}
		outcomeRows, err := q.HistoryOutcomes(ctx, repo.HistoryOutcomesParams{TimeZone: row.TimeZone, QueueID: row.ID, FromAt: &rng.fromAt, ToAt: &rng.toAt})
		if err != nil {
			return fmt.Errorf("history outcomes: %w", err)
		}
		joins, err := q.HistoryJoins(ctx, repo.HistoryJoinsParams{TimeZone: row.TimeZone, QueueID: row.ID, FromAt: rng.fromAt, ToAt: rng.toAt})
		if err != nil {
			return fmt.Errorf("history joins: %w", err)
		}
		counters, err := q.ListHistoryCounters(ctx, row.ID)
		if err != nil {
			return fmt.Errorf("list counters: %w", err)
		}
		out = summaryOf(rng, row.TimeZone, outcomeRows, joins, counters)
		return nil
	})
	return out, err
}

type tally struct {
	counts       map[string]int32
	waits        int32
	waitTotal    float64
	waitMax      float64
	services     int32
	serviceTotal float64
}

func (t *tally) add(r repo.HistoryOutcomesRow) {
	if t.counts == nil {
		t.counts = map[string]int32{}
	}
	t.counts[r.State] += r.Tickets
	t.waits += r.Waits
	t.waitTotal += r.WaitTotal
	if r.Waits > 0 {
		t.waitMax = math.Max(t.waitMax, r.WaitMax)
	}
	t.services += r.Services
	t.serviceTotal += r.ServiceTotal
}

func (t tally) figures() figures {
	f := figures{Served: t.counts["served"], NoShow: t.counts["no_show"], Left: t.counts["left"], Removed: t.counts["removed"], Cancelled: t.counts["cancelled"]}
	if t.waits > 0 {
		f.AvgWaitSeconds = seconds(t.waitTotal / float64(t.waits))
		f.MaxWaitSeconds = seconds(t.waitMax)
	}
	if t.services > 0 {
		f.AvgServiceSeconds = seconds(t.serviceTotal / float64(t.services))
	}
	return f
}

func seconds(v float64) *int32 {
	n := int32(math.Round(max(v, 0)))
	return &n
}

func summaryOf(rng dayRange, zone string, rows []repo.HistoryOutcomesRow, joins []repo.HistoryJoinsRow, counters []repo.ListHistoryCountersRow) summary {
	byDay := map[string]*tally{}
	byCounter := map[string]map[int64]*tally{}
	for _, r := range rows {
		day := r.Day.Time.Format(dateLayout)
		if byDay[day] == nil {
			byDay[day] = &tally{}
		}
		byDay[day].add(r)
		if !r.CounterID.Valid {
			continue
		}
		if byCounter[day] == nil {
			byCounter[day] = map[int64]*tally{}
		}
		if byCounter[day][r.CounterID.Int64] == nil {
			byCounter[day][r.CounterID.Int64] = &tally{}
		}
		byCounter[day][r.CounterID.Int64].add(r)
	}
	joined := map[string]int32{}
	for _, j := range joins {
		joined[j.Day.Time.Format(dateLayout)] = j.Tickets
	}
	out := summary{From: rng.from.Format(dateLayout), To: rng.to.Format(dateLayout), TimeZone: zone, Days: []summaryDay{}}
	for _, d := range rng.days() {
		day := d.Format(dateLayout)
		sd := summaryDay{Date: day, Joined: joined[day], Counters: []counterDay{}}
		if t := byDay[day]; t != nil {
			sd.Figures = t.figures()
		} else {
			sd.Figures = tally{}.figures()
		}
		for _, c := range counters {
			if t := byCounter[day][c.ID]; t != nil {
				sd.Counters = append(sd.Counters, counterDay{Counter: Counter{ID: c.ID, Position: c.Position, Name: c.Name}, Figures: t.figures()})
			}
		}
		out.Days = append(out.Days, sd)
	}
	return out
}

func rowOf(r repo.GetHistoryTicketRow, format ticketfmt.Format) ticketRow {
	out := ticketRow{
		ID:               r.ID,
		Number:           r.Number,
		Label:            format.Label(r.Number),
		DisplayName:      r.DisplayName,
		JoinedAt:         r.JoinedAt.UTC(),
		FirstCalledAt:    utc(r.FirstCalledAt),
		ServiceStartedAt: utc(r.ServiceStartedAt),
		EndedAt:          utc(r.EndedAt),
		Outcome:          r.State,
	}
	if r.Phone.Valid {
		out.Phone = &r.Phone.String
	}
	if r.FirstCalledAt != nil {
		out.WaitSeconds = seconds(r.FirstCalledAt.Sub(r.JoinedAt).Seconds())
	}
	if r.ServiceStartedAt != nil && r.EndedAt != nil {
		out.ServiceSeconds = seconds(r.EndedAt.Sub(*r.ServiceStartedAt).Seconds())
	}
	if r.CounterID.Valid {
		out.Counter = &Counter{ID: r.CounterID.Int64, Position: r.CounterPosition.Int32, Name: r.CounterName.String}
	}
	if r.EndedBy != nil {
		out.EndedBy = &Member{UserID: *r.EndedBy, DisplayName: r.EndedByName.String}
	}
	return out
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

type cursor struct {
	at time.Time
	id int64
}

func encodeCursor(c cursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte("h" + strconv.FormatInt(c.at.UnixMicro(), 10) + ":" + strconv.FormatInt(c.id, 10)))
}

func decodeCursor(s string) (cursor, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) < 4 || b[0] != 'h' {
		return cursor{}, false
	}
	at, id, ok := strings.Cut(string(b[1:]), ":")
	if !ok {
		return cursor{}, false
	}
	micros, err1 := strconv.ParseInt(at, 10, 64)
	n, err2 := strconv.ParseInt(id, 10, 64)
	if err1 != nil || err2 != nil || n < 1 {
		return cursor{}, false
	}
	return cursor{at: time.UnixMicro(micros).UTC(), id: n}, true
}
