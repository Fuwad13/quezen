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
	"github.com/jackc/pgx/v5/pgtype"
)

func memberCounter(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID) (*int64, error) {
	id, err := q.GetMemberCounter(ctx, repo.GetMemberCounterParams{QueueID: queueID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get member counter: %w", err)
	}
	return &id, nil
}

func CheckAt(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID, counterID int64) error {
	mine, err := memberCounter(ctx, q, queueID, userID)
	if err != nil {
		return err
	}
	if mine == nil || *mine != counterID {
		return errNotAtCounter
	}
	return nil
}

func checkMaySetState(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID, counterID int64) error {
	err := CheckAt(ctx, q, queueID, userID, counterID)
	if errors.Is(err, errNotAtCounter) {
		return queuecmd.Require(ctx, q, queueID, userID, access.TicketAnyCounter)
	}
	return err
}

func ForCall(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID, requested *int64) (repo.Counter, error) {
	target := requested
	if target == nil {
		mine, err := memberCounter(ctx, q, queueID, userID)
		if err != nil {
			return repo.Counter{}, err
		}
		if mine == nil {
			return repo.Counter{}, errNotAtCounter
		}
		target = mine
	}
	c, err := q.GetCounter(ctx, repo.GetCounterParams{ID: *target, QueueID: queueID})
	if errors.Is(err, pgx.ErrNoRows) && requested != nil {
		return repo.Counter{}, errUnknownCounter()
	}
	if err != nil {
		return repo.Counter{}, fmt.Errorf("get counter: %w", err)
	}
	if requested != nil {
		if err := CheckAt(ctx, q, queueID, userID, c.ID); err != nil {
			return repo.Counter{}, err
		}
	}
	if c.State == StateClosed {
		return repo.Counter{}, ErrClosed
	}
	return c, nil
}

func CheckMayLeave(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID) error {
	mine, err := memberCounter(ctx, q, queueID, userID)
	if err != nil || mine == nil {
		return err
	}
	members, err := q.CountCounterMembers(ctx, *mine)
	if err != nil {
		return fmt.Errorf("count counter members: %w", err)
	}
	if members > 1 {
		return nil
	}
	return checkFinished(ctx, q, *mine, errLastAtCounter)
}

func checkFinished(ctx context.Context, q repo.Querier, counterID int64, refusal error) error {
	unfinished, err := q.CounterHasUnfinishedTicket(ctx, pgtype.Int8{Int64: counterID, Valid: true})
	if err != nil {
		return fmt.Errorf("check unfinished tickets: %w", err)
	}
	if unfinished {
		return refusal
	}
	return nil
}

func Load(ctx context.Context, q repo.Querier, queueID int64) ([]Counter, error) {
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

func Public(ctx context.Context, q repo.Querier, queueID int64, publicNames string) ([]PublicCounter, map[int64]Place, error) {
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
		out = append(out, PublicCounter{Position: c.Position, Name: c.Name, State: c.State, Serving: []PublicServing{}, Called: []int32{}, CalledTickets: []PublicCalled{}})
	}
	for _, t := range tickets {
		i, ok := index[t.CounterID.Int64]
		if !ok {
			continue
		}
		var name *string
		if publicNames == "first_name" {
			if first := FirstName(t.DisplayName); first != "" {
				name = &first
			}
		}
		if t.State == "serving" {
			out[i].Serving = append(out[i].Serving, PublicServing{Number: t.Number, Name: name})
			continue
		}
		out[i].Called = append(out[i].Called, t.Number)
		out[i].CalledTickets = append(out[i].CalledTickets, PublicCalled{Number: t.Number, Name: name})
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
