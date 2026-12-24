package member

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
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

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (memberList, error) {
	var list memberList
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		_, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
			UserID:     userID,
			Permission: access.QueueView,
			QueueID:    queueID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		rows, err := q.ListQueueMembers(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list members: %w", err)
		}
		list.Members = make([]memberResponse, 0, len(rows))
		for _, row := range rows {
			list.Members = append(list.Members, toMember(repo.GetQueueMemberRow(row), userID))
		}
		return nil
	})
	return list, err
}

func (s *Service) Update(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, target uuid.UUID, req updateMemberRequest) (queuecmd.Response, error) {
	if err := checkUpdate(req); err != nil {
		return queuecmd.Response{}, err
	}
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueView)
		if err != nil {
			return 0, nil, err
		}
		if req.Role.Set {
			if err := queuecmd.Require(ctx, q, row.ID, userID, access.QueueManageMembers); err != nil {
				return 0, nil, err
			}
		}
		if req.CounterID.Set {
			if err := queuecmd.Require(ctx, q, row.ID, userID, access.CounterManage); err != nil {
				return 0, nil, err
			}
		}
		m, err := getMember(ctx, q, row.ID, target)
		if err != nil {
			return 0, nil, err
		}
		role := access.QueueRole(req.Role.Value)
		if req.Role.Set && m.Role == access.RoleHost {
			return 0, nil, errHostLocked
		}
		var counterEvent string
		var counterPayload any
		if req.CounterID.Set {
			var to *int64
			if !req.CounterID.Null {
				c, err := q.GetCounter(ctx, repo.GetCounterParams{ID: req.CounterID.Value, QueueID: row.ID})
				if errors.Is(err, pgx.ErrNoRows) {
					return 0, nil, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_id", Code: "not_allowed", Message: "is not a counter of this queue"})
				}
				if err != nil {
					return 0, nil, fmt.Errorf("get counter: %w", err)
				}
				to = &c.ID
			}
			if counterEvent, counterPayload, err = counter.Assign(ctx, q, row.ID, userID, target, to); err != nil {
				return 0, nil, err
			}
		}
		roleChanged := req.Role.Set && m.Role != role
		if roleChanged {
			if err := q.SetQueueMemberRole(ctx, repo.SetQueueMemberRoleParams{QueueID: row.ID, UserID: target, Role: role}); err != nil {
				return 0, nil, fmt.Errorf("set member role: %w", err)
			}
			payload := map[string]any{"user_id": target, "from": m.Role, "to": role}
			if counterEvent != "" {
				payload["counter"] = counterPayload
			}
			if err := bumpAndRecord(ctx, q, row.ID, userID, "member_role_changed", payload); err != nil {
				return 0, nil, err
			}
		} else if counterEvent != "" {
			if err := bumpAndRecord(ctx, q, row.ID, userID, counterEvent, counterPayload); err != nil {
				return 0, nil, err
			}
		}
		updated, err := getMember(ctx, q, row.ID, target)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, toMember(updated, userID), nil
	})
}

func checkUpdate(req updateMemberRequest) error {
	if !req.Role.Set && !req.CounterID.Set {
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "", Code: "no_fields", Message: "send at least one field to change"})
	}
	var fields []httpx.FieldError
	switch {
	case !req.Role.Set:
	case req.Role.Null:
		fields = append(fields, httpx.FieldError{Pointer: "/role", Code: "not_allowed", Message: "cannot be null"})
	case req.Role.Value != string(access.RoleManager) && req.Role.Value != string(access.RoleStaff):
		fields = append(fields, httpx.FieldError{Pointer: "/role", Code: "not_allowed", Message: "must be manager or staff"})
	}
	if req.CounterID.Set && !req.CounterID.Null && req.CounterID.Value < 1 {
		fields = append(fields, httpx.FieldError{Pointer: "/counter_id", Code: "not_allowed", Message: "is not a counter of this queue"})
	}
	if len(fields) > 0 {
		return queuecmd.ValidationFailed(fields...)
	}
	return nil
}

func (s *Service) Remove(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, target uuid.UUID) (queuecmd.Response, error) {
	leaving := target == userID
	permission := access.QueueManageMembers
	if leaving {
		permission = access.QueueView
	}
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, permission)
		if err != nil {
			return 0, nil, err
		}
		m, err := getMember(ctx, q, row.ID, target)
		if err != nil {
			return 0, nil, err
		}
		if m.Role == access.RoleHost {
			return 0, nil, errHostLocked
		}
		if err := remove(ctx, q, row.ID, userID, target); err != nil {
			return 0, nil, err
		}
		return http.StatusNoContent, nil, nil
	})
}

func Leave(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID) error {
	return remove(ctx, q, queueID, userID, userID)
}

func remove(ctx context.Context, q repo.Querier, queueID int64, actor, target uuid.UUID) error {
	if err := counter.CheckMayLeave(ctx, q, queueID, target); err != nil {
		return err
	}
	n, err := q.DeleteQueueMember(ctx, repo.DeleteQueueMemberParams{QueueID: queueID, UserID: target})
	if err != nil {
		return fmt.Errorf("delete member: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("delete member: %d rows", n)
	}
	payload := map[string]any{"user_id": target, "left": actor == target}
	return bumpAndRecord(ctx, q, queueID, actor, "member_removed", payload)
}

func getMember(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID) (repo.GetQueueMemberRow, error) {
	m, err := q.GetQueueMember(ctx, repo.GetQueueMemberParams{QueueID: queueID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.GetQueueMemberRow{}, errMemberNotFound
	}
	if err != nil {
		return repo.GetQueueMemberRow{}, fmt.Errorf("get member: %w", err)
	}
	return m, nil
}

func bumpAndRecord(ctx context.Context, q repo.Querier, queueID int64, userID uuid.UUID, event string, payload any) error {
	bumped, err := q.BumpQueueVersion(ctx, queueID)
	if err != nil {
		return fmt.Errorf("bump queue version: %w", err)
	}
	return queuecmd.InsertEvent(ctx, q, bumped.ID, bumped.Version, queuecmd.Event{Type: event, Actor: queuecmd.UserActor(userID), Payload: payload})
}
