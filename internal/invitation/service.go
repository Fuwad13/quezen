package invitation

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/limits"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	InvitationTTL = 7 * 24 * time.Hour

	statusPending        = "pending"
	onePendingConstraint = "queue_invitation_one_pending"
	memberAddedEventType = "member_added"
)

type Service struct {
	store postgresql.Store
}

func NewService(store postgresql.Store) *Service {
	return &Service{store: store}
}

func (s *Service) Create(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, req createInvitationRequest) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueManageMembers)
		if err != nil {
			return 0, nil, err
		}
		if err := q.ExpireLapsedInvitations(ctx, row.ID); err != nil {
			return 0, nil, fmt.Errorf("expire lapsed invitations: %w", err)
		}
		member, err := q.InvitationEmailIsMember(ctx, repo.InvitationEmailIsMemberParams{QueueID: row.ID, Email: req.Email})
		if err != nil {
			return 0, nil, fmt.Errorf("check member email: %w", err)
		}
		if member {
			return 0, nil, errAlreadyMember
		}
		pending, err := q.InvitationEmailIsPending(ctx, repo.InvitationEmailIsPendingParams{QueueID: row.ID, Email: req.Email})
		if err != nil {
			return 0, nil, fmt.Errorf("check pending email: %w", err)
		}
		if pending {
			return 0, nil, errInvitationPending
		}
		if err := checkMemberLimit(ctx, q, row.ID); err != nil {
			return 0, nil, err
		}
		open, err := q.CountPendingInvitations(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("count pending invitations: %w", err)
		}
		lim, err := limits.ForQueue(ctx, q, row.ID)
		if err != nil {
			return 0, nil, err
		}
		if open >= int64(lim.PendingInvitationsPerQueue) {
			return 0, nil, errInvitationLimit
		}
		inv, err := q.InsertInvitation(ctx, repo.InsertInvitationParams{
			QueueID:    row.ID,
			Email:      req.Email,
			Role:       req.Role,
			InvitedBy:  &userID,
			TtlSeconds: InvitationTTL.Seconds(),
		})
		if queuecmd.IsUniqueViolation(err, onePendingConstraint) {
			return 0, nil, errInvitationPending
		}
		if err != nil {
			return 0, nil, fmt.Errorf("insert invitation: %w", err)
		}
		return http.StatusCreated, invitationResponse{
			ID:        inv.ID,
			Email:     inv.Email,
			Role:      inv.Role,
			Status:    inv.Status,
			CreatedAt: inv.CreatedAt.UTC(),
			ExpiresAt: inv.ExpiresAt.UTC(),
		}, nil
	})
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (invitationList, error) {
	q := s.store.Queries()
	if _, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
		UserID:     userID,
		Permission: access.QueueManageMembers,
		QueueID:    queueID,
	}); errors.Is(err, pgx.ErrNoRows) {
		return invitationList{}, queuecmd.Refusal(ctx, q, queueID, userID, access.QueueManageMembers)
	} else if err != nil {
		return invitationList{}, fmt.Errorf("get queue: %w", err)
	}
	rows, err := q.ListQueueInvitations(ctx, queueID)
	if err != nil {
		return invitationList{}, fmt.Errorf("list invitations: %w", err)
	}
	list := invitationList{Invitations: make([]invitationResponse, 0, len(rows))}
	for _, row := range rows {
		list.Invitations = append(list.Invitations, invitationResponse{
			ID:        row.ID,
			Email:     row.Email,
			Role:      row.Role,
			Status:    row.Status,
			CreatedAt: row.CreatedAt.UTC(),
			ExpiresAt: row.ExpiresAt.UTC(),
		})
	}
	return list, nil
}

func (s *Service) Revoke(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, invitationID int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueManageMembers)
		if err != nil {
			return 0, nil, err
		}
		n, err := q.RevokeInvitation(ctx, repo.RevokeInvitationParams{ID: invitationID, QueueID: row.ID})
		if err != nil {
			return 0, nil, fmt.Errorf("revoke invitation: %w", err)
		}
		if n == 1 {
			return http.StatusNoContent, nil, nil
		}
		exists, err := q.InvitationExistsInQueue(ctx, repo.InvitationExistsInQueueParams{ID: invitationID, QueueID: row.ID})
		if err != nil {
			return 0, nil, fmt.Errorf("find invitation: %w", err)
		}
		if !exists {
			return 0, nil, errNotFound
		}
		return 0, nil, errNotPending
	})
}

func (s *Service) ListMine(ctx context.Context, userID uuid.UUID) (myInvitationList, error) {
	rows, err := s.store.Queries().ListMyInvitations(ctx, userID)
	if err != nil {
		return myInvitationList{}, fmt.Errorf("list my invitations: %w", err)
	}
	list := myInvitationList{Invitations: make([]myInvitation, 0, len(rows))}
	for _, row := range rows {
		item := myInvitation{
			ID:        row.ID,
			QueueName: row.QueueName,
			Role:      row.Role,
			CreatedAt: row.CreatedAt.UTC(),
			ExpiresAt: row.ExpiresAt.UTC(),
		}
		if row.InvitedByName.Valid {
			item.InvitedByName = &row.InvitedByName.String
		}
		list.Invitations = append(list.Invitations, item)
	}
	return list, nil
}

func (s *Service) Accept(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, invitationID int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		inv, err := q.LockMyInvitation(ctx, repo.LockMyInvitationParams{UserID: userID, ID: invitationID})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock invitation: %w", err)
		}
		if inv.Status != statusPending || inv.Lapsed {
			return 0, nil, errNotPending
		}
		_, err = q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: inv.QueueID, UserID: userID})
		if err == nil {
			return 0, nil, errAlreadyJoined
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, fmt.Errorf("get member role: %w", err)
		}
		if err := checkMemberLimit(ctx, q, inv.QueueID); err != nil {
			return 0, nil, err
		}
		if err := q.AddQueueMember(ctx, repo.AddQueueMemberParams{
			QueueID: inv.QueueID,
			UserID:  userID,
			Role:    access.QueueRole(inv.Role),
			AddedBy: inv.InvitedBy,
		}); err != nil {
			return 0, nil, fmt.Errorf("add member: %w", err)
		}
		if err := q.AcceptInvitation(ctx, repo.AcceptInvitationParams{ID: inv.ID, AcceptedBy: &userID}); err != nil {
			return 0, nil, fmt.Errorf("accept invitation: %w", err)
		}
		row, err := q.BumpQueueVersion(ctx, inv.QueueID)
		if err != nil {
			return 0, nil, fmt.Errorf("bump queue version: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, row.ID, row.Version, queuecmd.Event{
			Type:    memberAddedEventType,
			Actor:   queuecmd.UserActor(userID),
			Payload: map[string]any{"user_id": userID, "role": inv.Role, "invitation_id": inv.ID},
		}); err != nil {
			return 0, nil, err
		}
		return http.StatusOK, acceptedInvitation{
			QueueID:   row.ID,
			QueueName: row.Name,
			Role:      inv.Role,
			Version:   row.Version,
		}, nil
	})
}

func (s *Service) Decline(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, invitationID int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		inv, err := q.LockMyInvitationForDecline(ctx, repo.LockMyInvitationForDeclineParams{UserID: userID, ID: invitationID})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock invitation: %w", err)
		}
		if inv.Status != statusPending || inv.Lapsed {
			return 0, nil, errNotPending
		}
		if err := q.DeclineInvitation(ctx, inv.ID); err != nil {
			return 0, nil, fmt.Errorf("decline invitation: %w", err)
		}
		return http.StatusNoContent, nil, nil
	})
}

func checkMemberLimit(ctx context.Context, q repo.Querier, queueID int64) error {
	members, err := q.CountInvitationQueueMembers(ctx, queueID)
	if err != nil {
		return fmt.Errorf("count members: %w", err)
	}
	lim, err := limits.ForQueue(ctx, q, queueID)
	if err != nil {
		return err
	}
	if members >= int64(lim.MembersPerQueue) {
		return errMemberLimit
	}
	return nil
}
