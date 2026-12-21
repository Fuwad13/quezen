package counter

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type standing struct {
	anyCounter bool
	mine       int64
	onCounter  bool
	active     int32
	open       int32
}

func standingOf(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID) (standing, error) {
	var st standing
	ok, err := q.HasQueuePermission(ctx, repo.HasQueuePermissionParams{QueueID: queueID, UserID: userID, Permission: access.TicketAnyCounter})
	if err != nil {
		return st, fmt.Errorf("check permission: %w", err)
	}
	st.anyCounter = ok
	st.mine, err = q.GetMemberCounter(ctx, repo.GetMemberCounterParams{QueueID: queueID, UserID: userID})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return st, fmt.Errorf("get member counter: %w", err)
	default:
		st.onCounter = true
	}
	counts, err := q.CountCounters(ctx, queueID)
	if err != nil {
		return st, fmt.Errorf("count counters: %w", err)
	}
	st.active, st.open = counts.Active, counts.Open
	return st, nil
}

func (st standing) mayActAt(counterID int64) bool {
	return st.anyCounter || st.onCounter && st.mine == counterID || !st.onCounter && st.active == 1
}

func CheckAt(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, counterID int64) error {
	st, err := standingOf(ctx, q, queueID, userID)
	if err != nil {
		return err
	}
	if !st.mayActAt(counterID) {
		return queuecmd.Forbidden(access.TicketAnyCounter)
	}
	return nil
}

func ForCall(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, requested *int64) (repo.Counter, error) {
	st, err := standingOf(ctx, q, queueID, userID)
	if err != nil {
		return repo.Counter{}, err
	}
	var c repo.Counter
	switch {
	case requested != nil:
		c, err = q.GetCounter(ctx, repo.GetCounterParams{ID: *requested, QueueID: queueID})
		if errors.Is(err, pgx.ErrNoRows) {
			return repo.Counter{}, errUnknownCounter()
		}
	case st.onCounter:
		c, err = q.GetCounter(ctx, repo.GetCounterParams{ID: st.mine, QueueID: queueID})
	case st.active == 1:
		var all []repo.Counter
		all, err = q.ListCounters(ctx, queueID)
		if err == nil && len(all) != 1 {
			err = fmt.Errorf("expected one counter, found %d", len(all))
		}
		if err == nil {
			c = all[0]
		}
	case st.anyCounter:
		return repo.Counter{}, errChooseCounter()
	default:
		return repo.Counter{}, queuecmd.Forbidden(access.TicketAnyCounter)
	}
	if err != nil {
		return repo.Counter{}, fmt.Errorf("get counter: %w", err)
	}
	if !st.mayActAt(c.ID) {
		return repo.Counter{}, queuecmd.Forbidden(access.TicketAnyCounter)
	}
	if c.State == StateClosed {
		return repo.Counter{}, ErrClosed
	}
	return c, nil
}

func Load(ctx context.Context, q *repo.Queries, queueID int64) ([]Counter, error) {
	counters, err := q.ListCounters(ctx, queueID)
	if err != nil {
		return nil, fmt.Errorf("list counters: %w", err)
	}
	members, err := q.ListCounterMembers(ctx, queueID)
	if err != nil {
		return nil, fmt.Errorf("list counter members: %w", err)
	}
	tickets, err := q.ListCounterTickets(ctx, queueID)
	if err != nil {
		return nil, fmt.Errorf("list counter tickets: %w", err)
	}
	out := make([]Counter, 0, len(counters))
	index := make(map[int64]int, len(counters))
	for _, c := range counters {
		index[c.ID] = len(out)
		out = append(out, Counter{ID: c.ID, Position: c.Position, Name: c.Name, State: c.State, Members: []Member{}, Called: []Ticket{}})
	}
	for _, m := range members {
		if i, ok := index[m.CounterID]; ok {
			out[i].Members = append(out[i].Members, Member{UserID: m.UserID, DisplayName: m.DisplayName})
		}
	}
	for _, t := range tickets {
		i, ok := index[t.CounterID.Int64]
		if !ok {
			continue
		}
		ticket := Ticket{ID: t.ID, Number: t.Number}
		if t.State == "serving" {
			out[i].Serving = &ticket
		} else {
			out[i].Called = append(out[i].Called, ticket)
		}
	}
	return out, nil
}

func Public(ctx context.Context, q *repo.Queries, queueID int64, publicNames string) ([]PublicCounter, map[int64]Place, error) {
	counters, err := q.ListCounters(ctx, queueID)
	if err != nil {
		return nil, nil, fmt.Errorf("list counters: %w", err)
	}
	tickets, err := q.ListCounterTickets(ctx, queueID)
	if err != nil {
		return nil, nil, fmt.Errorf("list counter tickets: %w", err)
	}
	out := make([]PublicCounter, 0, len(counters))
	index := make(map[int64]int, len(counters))
	places := make(map[int64]Place, len(counters))
	for _, c := range counters {
		index[c.ID] = len(out)
		places[c.ID] = Place{Position: c.Position, Name: c.Name}
		out = append(out, PublicCounter{Position: c.Position, Name: c.Name, State: c.State, Serving: []PublicServing{}, Called: []int32{}})
	}
	for _, t := range tickets {
		i, ok := index[t.CounterID.Int64]
		if !ok {
			continue
		}
		if t.State != "serving" {
			out[i].Called = append(out[i].Called, t.Number)
			continue
		}
		s := PublicServing{Number: t.Number}
		if publicNames == "first_name" {
			if first := FirstName(t.DisplayName); first != "" {
				s.Name = &first
			}
		}
		out[i].Serving = append(out[i].Serving, s)
	}
	return out, places, nil
}

func FirstName(name string) string {
	fields := strings.Fields(name)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}
