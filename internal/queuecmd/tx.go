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

const MaxActiveTickets = 500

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

type CommandFunc func(q *repo.Queries) (int, any, error)

type ReplayFunc func(q *repo.Queries) (int, any, error)

func Run(ctx context.Context, pool *pgxpool.Pool, scope string, idem Idempotency, fn CommandFunc) (Response, error) {
	return run(ctx, pool, scope, idem, fn, nil)
}

func RunUnstored(ctx context.Context, pool *pgxpool.Pool, scope string, idem Idempotency, fn CommandFunc, replay ReplayFunc) (Response, error) {
	return run(ctx, pool, scope, idem, fn, replay)
}

func RunLocked(ctx context.Context, pool *pgxpool.Pool, fn CommandFunc) (Response, error) {
	var resp Response
	err := postgresql.WithTx(ctx, pool, func(q *repo.Queries) error {
		if err := q.SetLockTimeout(ctx); err != nil {
			return fmt.Errorf("set lock timeout: %w", err)
		}
		var err error
		resp, err = encode(fn(q))
		return err
	})
	if IsLockTimeout(err) {
		return Response{}, ErrQueueBusy
	}
	return resp, err
}

func run(ctx context.Context, pool *pgxpool.Pool, scope string, idem Idempotency, fn CommandFunc, replay ReplayFunc) (Response, error) {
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
			if replay == nil {
				resp = Response{Status: int(rec.ResponseStatus), Body: rec.ResponseBody}
				return nil
			}
			resp, err = encode(replay(q))
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("get idempotency record: %w", err)
		}
		if resp, err = encode(fn(q)); err != nil {
			return err
		}
		stored := resp.Body
		if replay != nil {
			stored = nil
		}
		if err := q.CreateIdempotencyRecord(ctx, repo.CreateIdempotencyRecordParams{
			Scope:          scope,
			Key:            idem.Key,
			RequestHash:    idem.RequestHash,
			ResponseStatus: int32(resp.Status),
			ResponseBody:   stored,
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

func encode(status int, body any, err error) (Response, error) {
	if err != nil {
		return Response{}, err
	}
	resp := Response{Status: status}
	if body != nil {
		if resp.Body, err = json.Marshal(body); err != nil {
			return Response{}, fmt.Errorf("encode response: %w", err)
		}
	}
	return resp, nil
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

func Require(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID, permission access.Permission) error {
	ok, err := q.HasQueuePermission(ctx, repo.HasQueuePermissionParams{QueueID: queueID, UserID: userID, Permission: permission})
	if err != nil {
		return fmt.Errorf("check permission: %w", err)
	}
	if !ok {
		return Forbidden(permission)
	}
	return nil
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
