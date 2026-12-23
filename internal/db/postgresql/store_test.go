package postgresql_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestStore(t *testing.T) {
	ctx := context.Background()
	store := postgresql.NewStore(pgtest.New(t))
	create := func(q repo.Querier, id uuid.UUID) error {
		_, err := q.CreateUser(ctx, repo.CreateUserParams{ID: id, Email: id.String() + "@example.test", DisplayName: "Test user"})
		return err
	}

	committed := uuid.New()
	if err := store.InTx(ctx, func(q repo.Querier) error { return create(q, committed) }); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Queries().GetUserByID(ctx, committed); err != nil {
		t.Fatalf("committed user: %v", err)
	}

	rolledBack := uuid.New()
	boom := errors.New("boom")
	err := store.InTx(ctx, func(q repo.Querier) error {
		if err := create(q, rolledBack); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("InTx() error = %v, want boom", err)
	}
	if _, err := store.Queries().GetUserByID(ctx, rolledBack); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("rolled back user: %v, want no rows", err)
	}

	err = store.InSnapshot(ctx, func(q repo.Querier) error { return create(q, uuid.New()) })
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "25006" {
		t.Fatalf("write in InSnapshot() = %v, want 25006", err)
	}
}
