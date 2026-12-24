package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const undefinedTable = "42P01"

var ErrSchemaBehind = errors.New("database migrations are behind this build")

func CheckSchema(ctx context.Context, pool *pgxpool.Pool, stamp string) error {
	if stamp == "" {
		return nil
	}
	want, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return fmt.Errorf("parse schema version: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	var have int64
	err = pool.QueryRow(queryCtx, "SELECT coalesce(max(version_id), 0) FROM goose_db_version WHERE is_applied").Scan(&have)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == undefinedTable {
		return fmt.Errorf("%w: need %d, none applied", ErrSchemaBehind, want)
	}
	if err != nil {
		return fmt.Errorf("read migration version: %w", err)
	}
	if have < want {
		return fmt.Errorf("%w: need %d, at %d", ErrSchemaBehind, want, have)
	}
	return nil
}
