package counter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	pool *pgxpool.Pool
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (list, error) {
	var out list
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{UserID: userID, Permission: access.QueueView, QueueID: queueID})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		out, err = listOf(ctx, q, row.ID, row.Version)
		return err
	})
	return out, err
}

func (s *Service) Rename(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64, req renameRequest) (queuecmd.Response, error) {
	name := strings.TrimSpace(req.Name)
	switch n := utf8.RuneCountInString(name); {
	case n == 0:
		return queuecmd.Response{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/name", Code: "required", Message: "is required"})
	case n > maxNameLen:
		return queuecmd.Response{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/name", Code: "too_long", Message: fmt.Sprintf("must be at most %d characters", maxNameLen)})
	}
	return s.command(ctx, userID, idem, queueID, counterID, access.CounterManage, func(q *repo.Queries, c repo.Counter) (string, any, error) {
		if c.Name == name {
			return "", nil, nil
		}
		if _, err := q.RenameCounter(ctx, repo.RenameCounterParams{ID: c.ID, Name: name}); err != nil {
			return "", nil, fmt.Errorf("rename counter: %w", err)
		}
		return "counters_changed", map[string]any{"counter_id": c.ID, "name": map[string]string{"from": c.Name, "to": name}}, nil
	})
}

func (s *Service) Join(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, counterID, access.TicketOperate, func(q *repo.Queries, c repo.Counter) (string, any, error) {
		return Assign(ctx, q, c.QueueID, userID, userID, &c.ID)
	})
}

func (s *Service) Leave(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, 0, access.TicketOperate, func(q *repo.Queries, _ repo.Counter) (string, any, error) {
		return Assign(ctx, q, queueID, userID, userID, nil)
	})
}

func (s *Service) Open(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64) (queuecmd.Response, error) {
	return s.setState(ctx, userID, idem, queueID, counterID, StateClosed, StateOpen, "counter_opened")
}

func (s *Service) Close(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64) (queuecmd.Response, error) {
	return s.setState(ctx, userID, idem, queueID, counterID, StateOpen, StateClosed, "counter_closed")
}

func (s *Service) setState(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64, from, to, event string) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, counterID, access.TicketOperate, func(q *repo.Queries, c repo.Counter) (string, any, error) {
		if err := CheckAt(ctx, q, c.QueueID, userID, c.ID); err != nil {
			return "", nil, err
		}
		if c.State != from {
			return "", nil, queuecmd.TicketInvalidTransition(c.State)
		}
		if _, err := q.SetCounterState(ctx, repo.SetCounterStateParams{ID: c.ID, State: to}); err != nil {
			return "", nil, fmt.Errorf("set counter state: %w", err)
		}
		return event, map[string]any{"counter_id": c.ID}, nil
	})
}

func Assign(ctx context.Context, q *repo.Queries, queueID int64, actor, target uuid.UUID, counterID *int64) (string, any, error) {
	current, err := q.GetMemberCounter(ctx, repo.GetMemberCounterParams{QueueID: queueID, UserID: target})
	var from *int64
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return "", nil, fmt.Errorf("get member counter: %w", err)
	default:
		from = &current
	}
	switch {
	case counterID == nil && from == nil, counterID != nil && from != nil && *from == *counterID:
		return "", nil, nil
	case counterID == nil:
		if _, err := q.UnassignCounterMember(ctx, repo.UnassignCounterMemberParams{QueueID: queueID, UserID: target}); err != nil {
			return "", nil, fmt.Errorf("unassign counter: %w", err)
		}
	default:
		if err := q.AssignCounterMember(ctx, repo.AssignCounterMemberParams{QueueID: queueID, UserID: target, CounterID: *counterID, AssignedBy: &actor}); err != nil {
			return "", nil, fmt.Errorf("assign counter: %w", err)
		}
	}
	return "counter_member_assigned", map[string]any{"user_id": target, "from": from, "to": counterID}, nil
}

func Find(ctx context.Context, q *repo.Queries, queueID, counterID int64) (repo.Counter, error) {
	c, err := q.GetCounter(ctx, repo.GetCounterParams{ID: counterID, QueueID: queueID})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Counter{}, errNotFound
	}
	if err != nil {
		return repo.Counter{}, fmt.Errorf("get counter: %w", err)
	}
	return c, nil
}

type changeFunc func(q *repo.Queries, c repo.Counter) (event string, payload any, err error)

func (s *Service) command(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64, permission access.Permission, fn changeFunc) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.pool, queuecmd.UserScope(userID), idem, func(q *repo.Queries) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, permission)
		if err != nil {
			return 0, nil, err
		}
		var c repo.Counter
		if counterID != 0 {
			if c, err = Find(ctx, q, row.ID, counterID); err != nil {
				return 0, nil, err
			}
		}
		event, payload, err := fn(q, c)
		if err != nil {
			return 0, nil, err
		}
		version := row.Version
		if event != "" {
			bumped, err := q.BumpQueueVersion(ctx, row.ID)
			if err != nil {
				return 0, nil, fmt.Errorf("bump queue version: %w", err)
			}
			if err := queuecmd.InsertEvent(ctx, q, bumped.ID, bumped.Version, queuecmd.Event{Type: event, Actor: queuecmd.UserActor(userID), Payload: payload}); err != nil {
				return 0, nil, err
			}
			version = bumped.Version
		}
		list, err := listOf(ctx, q, row.ID, version)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, list, nil
	})
}

func listOf(ctx context.Context, q *repo.Queries, queueID, version int64) (list, error) {
	counters, err := Load(ctx, q, queueID)
	if err != nil {
		return list{}, err
	}
	return list{Version: version, Counters: counters}, nil
}
