package counter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/limits"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Service struct {
	store postgresql.Store
}

func NewService(store postgresql.Store) *Service {
	return &Service{store: store}
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (list, error) {
	var out list
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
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

func (s *Service) Add(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, req addRequest) (queuecmd.Response, error) {
	var name string
	if req.Name != nil {
		var err error
		if name, err = cleanName(*req.Name); err != nil {
			return queuecmd.Response{}, err
		}
	}
	return s.command(ctx, userID, idem, queueID, 0, access.CounterManage, func(q repo.Querier, _ repo.Counter) (string, any, error) {
		added, err := Add(ctx, q, queueID, name)
		if err != nil {
			return "", nil, err
		}
		return "counters_changed", map[string]any{"from": added.Position - 1, "to": added.Position, "added": map[string]any{"id": added.ID, "name": added.Name}}, nil
	})
}

func (s *Service) Delete(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, counterID, access.CounterManage, func(q repo.Querier, c repo.Counter) (string, any, error) {
		counters, err := q.ListCounters(ctx, queueID)
		if err != nil {
			return "", nil, fmt.Errorf("list counters: %w", err)
		}
		if len(counters) == 1 {
			return "", nil, errLastCounter
		}
		if err := checkFinished(ctx, q, c.ID, errDeleteBusy); err != nil {
			return "", nil, err
		}
		if err := q.UnassignCounterMembers(ctx, c.ID); err != nil {
			return "", nil, fmt.Errorf("unassign counter members: %w", err)
		}
		if err := q.RemoveCounter(ctx, c.ID); err != nil {
			return "", nil, fmt.Errorf("remove counter: %w", err)
		}
		for _, later := range counters[c.Position:] {
			if err := q.SetCounterPosition(ctx, repo.SetCounterPositionParams{ID: later.ID, Position: later.Position - 1}); err != nil {
				return "", nil, fmt.Errorf("move counter up: %w", err)
			}
		}
		return "counters_changed", map[string]any{"from": len(counters), "to": len(counters) - 1, "removed": map[string]any{"id": c.ID, "name": c.Name}}, nil
	})
}

func (s *Service) Rename(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64, req renameRequest) (queuecmd.Response, error) {
	name, err := cleanName(req.Name)
	if err != nil {
		return queuecmd.Response{}, err
	}
	return s.command(ctx, userID, idem, queueID, counterID, access.CounterManage, func(q repo.Querier, c repo.Counter) (string, any, error) {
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
	return s.command(ctx, userID, idem, queueID, counterID, access.TicketOperate, func(q repo.Querier, c repo.Counter) (string, any, error) {
		return Assign(ctx, q, c.QueueID, userID, userID, &c.ID)
	})
}

func (s *Service) Leave(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, 0, access.TicketOperate, func(q repo.Querier, _ repo.Counter) (string, any, error) {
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
	return s.command(ctx, userID, idem, queueID, counterID, access.TicketOperate, func(q repo.Querier, c repo.Counter) (string, any, error) {
		if err := checkMaySetState(ctx, q, c.QueueID, userID, c.ID); err != nil {
			return "", nil, err
		}
		if c.State != from {
			return "", nil, queuecmd.TicketInvalidTransition(c.State)
		}
		if to == StateClosed {
			if err := checkFinished(ctx, q, c.ID, errCloseBusy); err != nil {
				return "", nil, err
			}
		}
		if _, err := q.SetCounterState(ctx, repo.SetCounterStateParams{ID: c.ID, State: to}); err != nil {
			return "", nil, fmt.Errorf("set counter state: %w", err)
		}
		return event, map[string]any{"counter_id": c.ID}, nil
	})
}

func Assign(ctx context.Context, q repo.Querier, queueID int64, actor, target uuid.UUID, counterID *int64) (string, any, error) {
	from, err := memberCounter(ctx, q, queueID, target)
	if err != nil {
		return "", nil, err
	}
	if counterID == nil && from == nil || counterID != nil && from != nil && *from == *counterID {
		return "", nil, nil
	}
	if err := CheckMayLeave(ctx, q, queueID, target); err != nil {
		return "", nil, err
	}
	if counterID == nil {
		if _, err := q.UnassignCounterMember(ctx, repo.UnassignCounterMemberParams{QueueID: queueID, UserID: target}); err != nil {
			return "", nil, fmt.Errorf("unassign counter: %w", err)
		}
	} else {
		if err := q.AssignCounterMember(ctx, repo.AssignCounterMemberParams{QueueID: queueID, UserID: target, CounterID: *counterID, AssignedBy: &actor}); err != nil {
			return "", nil, fmt.Errorf("assign counter: %w", err)
		}
	}
	return "counter_member_assigned", map[string]any{"user_id": target, "from": from, "to": counterID}, nil
}

func Add(ctx context.Context, q repo.Querier, queueID int64, name string) (repo.Counter, error) {
	counters, err := q.ListCounters(ctx, queueID)
	if err != nil {
		return repo.Counter{}, fmt.Errorf("list counters: %w", err)
	}
	lim, err := limits.ForQueue(ctx, q, queueID)
	if err != nil {
		return repo.Counter{}, err
	}
	if len(counters) >= int(lim.CountersPerQueue) {
		return repo.Counter{}, errLimit(lim.CountersPerQueue)
	}
	position := len(counters) + 1
	if name == "" {
		name = defaultName(counters, position)
	}
	added, err := q.AddCounter(ctx, repo.AddCounterParams{QueueID: queueID, Position: int32(position), Name: name})
	if err != nil {
		return repo.Counter{}, fmt.Errorf("add counter: %w", err)
	}
	return added, nil
}

func defaultName(counters []repo.Counter, from int) string {
	for n := from; ; n++ {
		name := fmt.Sprintf("Counter %d", n)
		if !slices.ContainsFunc(counters, func(c repo.Counter) bool { return strings.EqualFold(c.Name, name) }) {
			return name
		}
	}
}

func cleanName(name string) (string, error) {
	name = strings.TrimSpace(name)
	switch n := utf8.RuneCountInString(name); {
	case n == 0:
		return "", queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/name", Code: "required", Message: "is required"})
	case n > maxNameLen:
		return "", queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/name", Code: "too_long", Message: fmt.Sprintf("must be at most %d characters", maxNameLen)})
	}
	return name, nil
}

func Find(ctx context.Context, q repo.Querier, queueID, counterID int64) (repo.Counter, error) {
	c, err := q.GetCounter(ctx, repo.GetCounterParams{ID: counterID, QueueID: queueID})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Counter{}, errNotFound
	}
	if err != nil {
		return repo.Counter{}, fmt.Errorf("get counter: %w", err)
	}
	return c, nil
}

type changeFunc func(q repo.Querier, c repo.Counter) (event string, payload any, err error)

func (s *Service) command(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, counterID int64, permission access.Permission, fn changeFunc) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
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

func listOf(ctx context.Context, q repo.Querier, queueID, version int64) (list, error) {
	counters, err := Load(ctx, q, queueID)
	if err != nil {
		return list{}, err
	}
	return list{Version: version, Counters: counters}, nil
}
