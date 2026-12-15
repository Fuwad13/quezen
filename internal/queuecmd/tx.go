package queuecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Idempotency struct {
	Key         uuid.UUID
	RequestHash []byte
}

type Response struct {
	Status int
	Body   []byte
}

func UserScope(userID uuid.UUID) string {
	return "user:" + userID.String()
}

func Run(ctx context.Context, pool *pgxpool.Pool, scope string, idem Idempotency, fn func(q *repo.Queries) (int, any, error)) (Response, error) {
	var resp Response
	err := postgresql.WithTx(ctx, pool, func(q *repo.Queries) error {
		if err := q.SetLockTimeout(ctx); err != nil {
			return fmt.Errorf("set lock timeout: %w", err)
		}
		if err := q.LockIdempotencyKey(ctx, scope+":"+idem.Key.String()); err != nil {
			return fmt.Errorf("lock idempotency key: %w", err)
		}
		rec, err := q.GetIdempotencyRecord(ctx, repo.GetIdempotencyRecordParams{Scope: scope, Key: idem.Key})
		if err == nil {
			if !bytes.Equal(rec.RequestHash, idem.RequestHash) {
				return ErrKeyReused
			}
			resp = Response{Status: int(rec.ResponseStatus), Body: rec.ResponseBody}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("get idempotency record: %w", err)
		}
		status, body, err := fn(q)
		if err != nil {
			return err
		}
		resp.Status = status
		if body != nil {
			if resp.Body, err = json.Marshal(body); err != nil {
				return fmt.Errorf("encode response: %w", err)
			}
		}
		if err := q.CreateIdempotencyRecord(ctx, repo.CreateIdempotencyRecordParams{
			Scope:          scope,
			Key:            idem.Key,
			RequestHash:    idem.RequestHash,
			ResponseStatus: int32(resp.Status),
			ResponseBody:   resp.Body,
		}); err != nil {
			return fmt.Errorf("store idempotency record: %w", err)
		}
		return nil
	})
	if IsLockTimeout(err) {
		return Response{}, ErrQueueBusy
	}
	return resp, err
}

func LockQueue(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, permission access.Permission) (repo.Queue, error) {
	row, err := q.LockQueueWithPermission(ctx, repo.LockQueueWithPermissionParams{
		UserID:     userID,
		Permission: permission,
		QueueID:    queueID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Queue{}, Refusal(ctx, q, queueID, userID, permission)
	}
	if err != nil {
		return repo.Queue{}, fmt.Errorf("lock queue: %w", err)
	}
	return row, nil
}

func Refusal(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, permission access.Permission) error {
	_, err := q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: queueID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("get member role: %w", err)
	}
	return Forbidden(permission)
}
