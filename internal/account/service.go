package account

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const statusActive = "active"

type Service struct {
	store postgresql.Store
}

func NewService(store postgresql.Store) *Service {
	return &Service{store: store}
}

func (s *Service) Delete(ctx context.Context, userID uuid.UUID) (queuecmd.Response, error) {
	resp, err := queuecmd.RunLocked(ctx, s.store, func(q repo.Querier) (int, any, error) {
		if err := deleteAccount(ctx, q, userID); err != nil {
			return 0, nil, err
		}
		return http.StatusNoContent, nil, nil
	})
	if isDeadlock(err) {
		return queuecmd.Response{}, queuecmd.ErrQueueBusy
	}
	return resp, err
}

func deleteAccount(ctx context.Context, q repo.Querier, userID uuid.UUID) error {
	locked, err := q.LockAccountQueues(ctx, userID)
	if err != nil {
		return fmt.Errorf("lock queues: %w", err)
	}
	user, err := q.LockAccount(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return errSignedOut
	}
	if err != nil {
		return fmt.Errorf("lock account: %w", err)
	}
	if user.Status != statusActive {
		return errDisabled
	}
	queues, err := q.ListAccountQueues(ctx, userID)
	if err != nil {
		return fmt.Errorf("list queues: %w", err)
	}

	hosted := []int64{}
	for _, row := range queues {
		if !slices.Contains(locked, row.ID) {
			return queuecmd.ErrQueueBusy
		}
		if row.Role == access.RoleHost {
			hosted = append(hosted, row.ID)
			continue
		}
		if err := leave(ctx, q, row, userID); err != nil {
			return err
		}
	}

	if err := q.DeleteQueueAnswers(ctx, hosted); err != nil {
		return fmt.Errorf("delete stored queue answers: %w", err)
	}
	if err := q.DeleteQueues(ctx, hosted); err != nil {
		return fmt.Errorf("delete hosted queues: %w", err)
	}
	for _, row := range queues {
		if row.Role != access.RoleHost || row.Deleted {
			continue
		}
		if err := q.NotifyQueueChanged(ctx, repo.NotifyQueueChangedParams{QueueID: row.ID, Version: row.Version + 1}); err != nil {
			return fmt.Errorf("notify queue deleted: %w", err)
		}
	}

	if err := q.DeleteAccountAnswers(ctx, userID); err != nil {
		return fmt.Errorf("delete stored account answers: %w", err)
	}
	if err := q.DeleteAnsweredInvitations(ctx, user.Email); err != nil {
		return fmt.Errorf("delete answered invitations: %w", err)
	}
	n, err := q.DeleteAccount(ctx, userID)
	if err != nil {
		return fmt.Errorf("delete account: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("delete account: %d rows", n)
	}
	return nil
}

func leave(ctx context.Context, q repo.Querier, row repo.ListAccountQueuesRow, userID uuid.UUID) error {
	if row.Deleted {
		if _, err := q.DeleteQueueMember(ctx, repo.DeleteQueueMemberParams{QueueID: row.ID, UserID: userID}); err != nil {
			return fmt.Errorf("delete member of deleted queue: %w", err)
		}
		return nil
	}
	err := member.Leave(ctx, q, row.ID, userID)
	var refused *queuecmd.Error
	if errors.As(err, &refused) {
		named := *refused
		named.Detail = fmt.Sprintf("You are the last member at a counter in %q. Serve, skip or move back the people called to it or being served there, then delete your account.", row.Name)
		return &named
	}
	return err
}

func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}
