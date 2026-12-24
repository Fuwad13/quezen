package postgresql_test

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
)

func TestCheckSchema(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	var version int64
	if err := pool.QueryRow(ctx, `SELECT max(version_id) FROM goose_db_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		stamp  string
		behind bool
	}{
		"no stamp":         {stamp: ""},
		"same version":     {stamp: strconv.FormatInt(version, 10)},
		"database ahead":   {stamp: strconv.FormatInt(version-1, 10)},
		"database behind":  {stamp: strconv.FormatInt(version+1, 10), behind: true},
		"stamp far behind": {stamp: "1"},
	} {
		t.Run(name, func(t *testing.T) {
			err := postgresql.CheckSchema(ctx, pool, tc.stamp)
			if tc.behind != errors.Is(err, postgresql.ErrSchemaBehind) || !tc.behind && err != nil {
				t.Fatalf("CheckSchema(%q) = %v", tc.stamp, err)
			}
		})
	}

	if err := postgresql.CheckSchema(ctx, pool, "abc"); err == nil || errors.Is(err, postgresql.ErrSchemaBehind) {
		t.Fatalf("a stamp that is not a number gave %v", err)
	}
}

func TestCheckSchemaNeverMigrated(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	if _, err := pool.Exec(ctx, `DROP TABLE goose_db_version`); err != nil {
		t.Fatal(err)
	}
	if err := postgresql.CheckSchema(ctx, pool, "1"); !errors.Is(err, postgresql.ErrSchemaBehind) {
		t.Fatalf("CheckSchema = %v", err)
	}
	if err := postgresql.CheckSchema(ctx, pool, ""); err != nil {
		t.Fatalf("CheckSchema with no stamp = %v", err)
	}
}
