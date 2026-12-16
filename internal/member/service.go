package member

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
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

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (memberList, error) {
	var list memberList
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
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

func (s *Service) ChangeRole(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, target uuid.UUID, role access.QueueRole) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.pool, queuecmd.UserScope(userID), idem, func(q *repo.Queries) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueManageMembers)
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
		if m.Role == role {
			return http.StatusOK, toMember(m, userID), nil
		}
		if err := q.SetQueueMemberRole(ctx, repo.SetQueueMemberRoleParams{QueueID: row.ID, UserID: target, Role: role}); err != nil {
			return 0, nil, fmt.Errorf("set member role: %w", err)
		}
		payload := map[string]any{"user_id": target, "from": m.Role, "to": role}
		if err := bumpAndRecord(ctx, q, row.ID, userID, "member_role_changed", payload); err != nil {
			return 0, nil, err
		}
		m.Role = role
		return http.StatusOK, toMember(m, userID), nil
	})
}

func (s *Service) Remove(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, target uuid.UUID) (queuecmd.Response, error) {
	leaving := target == userID
	permission := access.QueueManageMembers
	if leaving {
		permission = access.QueueView
	}
	return queuecmd.Run(ctx, s.pool, queuecmd.UserScope(userID), idem, func(q *repo.Queries) (int, any, error) {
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
		n, err := q.DeleteQueueMember(ctx, repo.DeleteQueueMemberParams{QueueID: row.ID, UserID: target})
		if err != nil {
			return 0, nil, fmt.Errorf("delete member: %w", err)
		}
		if n != 1 {
			return 0, nil, fmt.Errorf("delete member: %d rows", n)
		}
		payload := map[string]any{"user_id": target, "left": leaving}
		if err := bumpAndRecord(ctx, q, row.ID, userID, "member_removed", payload); err != nil {
			return 0, nil, err
		}
		return http.StatusNoContent, nil, nil
	})
}

func getMember(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID) (repo.GetQueueMemberRow, error) {
	m, err := q.GetQueueMember(ctx, repo.GetQueueMemberParams{QueueID: queueID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.GetQueueMemberRow{}, errMemberNotFound
	}
	if err != nil {
		return repo.GetQueueMemberRow{}, fmt.Errorf("get member: %w", err)
	}
	return m, nil
}

func bumpAndRecord(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, event string, payload any) error {
	bumped, err := q.BumpQueueVersion(ctx, queueID)
	if err != nil {
		return fmt.Errorf("bump queue version: %w", err)
	}
	return queuecmd.InsertEvent(ctx, q, bumped.ID, bumped.Version, queuecmd.Event{Type: event, Actor: queuecmd.UserActor(userID), Payload: payload})
}
