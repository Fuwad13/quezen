package postgresql

import (
	"context"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store interface {
	Queries() repo.Querier
	InTx(ctx context.Context, fn func(q repo.Querier) error) error
	InSnapshot(ctx context.Context, fn func(q repo.Querier) error) error
}

type pgStore struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) Store {
	return pgStore{pool: pool}
}

func (s pgStore) Queries() repo.Querier {
	return repo.New(s.pool)
}

func (s pgStore) InTx(ctx context.Context, fn func(q repo.Querier) error) error {
	return WithTx(ctx, s.pool, func(q *repo.Queries) error { return fn(q) })
}

func (s pgStore) InSnapshot(ctx context.Context, fn func(q repo.Querier) error) error {
	return WithSnapshot(ctx, s.pool, func(q *repo.Queries) error { return fn(q) })
}
