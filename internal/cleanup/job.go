package cleanup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"go.uber.org/zap"
)

const (
	interval    = time.Hour
	batchSize   = 500
	stepTimeout = 2 * time.Minute
)

type Removed struct {
	IdempotencyRecords int64
	Sessions           int64
	PushSubscriptions  int64
	Queues             int64
}

type Job struct {
	store         postgresql.Store
	retentionDays int32
	batch         int32
	logger        *zap.SugaredLogger
}

func NewJob(store postgresql.Store, retentionDays int, logger *zap.SugaredLogger) *Job {
	return &Job{store: store, retentionDays: int32(retentionDays), batch: batchSize, logger: logger}
}

func (j *Job) Run(ctx context.Context) {
	j.logger.Infow("cleanup job started", "deleted_queue_retention_days", j.retentionDays)
	defer j.logger.Infow("cleanup job stopped")
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		removed, err := j.RunOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			j.logger.Errorw("cleanup pass failed", "error", err)
		}
		if removed != (Removed{}) {
			j.logger.Infow("cleanup pass", "idempotency_records", removed.IdempotencyRecords, "sessions", removed.Sessions, "push_subscriptions", removed.PushSubscriptions, "queues", removed.Queues)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (j *Job) RunOnce(ctx context.Context) (Removed, error) {
	var removed Removed
	var errs [4]error
	removed.IdempotencyRecords, errs[0] = j.inBatches(ctx, "delete idempotency records", repo.Querier.DeleteOldIdempotencyRecords)
	removed.Sessions, errs[1] = j.inBatches(ctx, "delete sessions", repo.Querier.DeleteExpiredAuthSessions)
	removed.PushSubscriptions, errs[2] = j.inBatches(ctx, "delete push subscriptions", repo.Querier.DeleteOldPushSubscriptions)
	removed.Queues, errs[3] = j.purgeQueues(ctx)
	return removed, errors.Join(errs[:]...)
}

func (j *Job) inBatches(ctx context.Context, what string, remove func(repo.Querier, context.Context, int32) (int64, error)) (int64, error) {
	var total int64
	for {
		n, err := j.inTx(ctx, func(ctx context.Context, q repo.Querier) (int64, error) {
			return remove(q, ctx, j.batch)
		})
		if err != nil {
			return total, fmt.Errorf("%s: %w", what, err)
		}
		total += n
		if n < int64(j.batch) {
			return total, nil
		}
	}
}

func (j *Job) purgeQueues(ctx context.Context) (int64, error) {
	ids, err := j.store.Queries().ListPurgeableQueues(ctx, j.retentionDays)
	if err != nil {
		return 0, fmt.Errorf("list deleted queues: %w", err)
	}
	var total int64
	var errs []error
	for _, id := range ids {
		if ctx.Err() != nil {
			return total, errors.Join(append(errs, ctx.Err())...)
		}
		n, err := j.inTx(ctx, func(ctx context.Context, q repo.Querier) (int64, error) {
			return q.PurgeQueue(ctx, repo.PurgeQueueParams{ID: id, RetentionDays: j.retentionDays})
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("purge queue %d: %w", id, err))
			continue
		}
		total += n
	}
	return total, errors.Join(errs...)
}

func (j *Job) inTx(ctx context.Context, fn func(ctx context.Context, q repo.Querier) (int64, error)) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	var n int64
	err := j.store.InTx(ctx, func(q repo.Querier) error {
		var err error
		n, err = fn(ctx, q)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}
