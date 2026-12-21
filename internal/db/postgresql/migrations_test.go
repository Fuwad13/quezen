package postgresql_test

import (
	"context"
	"os"
	"testing"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

const beforeCounters = 20261221105234

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

func TestCountersBackfill(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(ctx, beforeCounters); err != nil {
		t.Fatal(err)
	}
	var queueID int64
	if err := pool.QueryRow(ctx, `INSERT INTO queue (slug, name) VALUES ('migtest00001', 'Q') RETURNING id`).Scan(&queueID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, called_at, service_started_at)
VALUES
    ($1, 1, 1, 'A', decode(repeat('01', 32), 'hex'), 'called', 1, now(), NULL),
    ($1, 1, 2, 'B', decode(repeat('02', 32), 'hex'), 'serving', 2, now(), now()),
    ($1, 1, 3, 'C', decode(repeat('03', 32), 'hex'), 'waiting', 3, NULL, NULL)`, queueID); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	var counters int
	var name string
	if err := pool.QueryRow(ctx, `SELECT count(*), min(name) FROM counter WHERE queue_id = $1 AND position = 1 AND removed_at IS NULL`, queueID).Scan(&counters, &name); err != nil {
		t.Fatal(err)
	}
	if counters != 1 || name != "Counter 1" {
		t.Fatalf("counters = %d, name %q", counters, name)
	}
	rows, err := pool.Query(ctx, `SELECT t.state, c.name FROM ticket t LEFT JOIN counter c ON c.id = t.counter_id WHERE t.queue_id = $1 ORDER BY t.number`, queueID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := map[string]*string{"called": &name, "serving": &name, "waiting": nil}
	for rows.Next() {
		var state string
		var counter *string
		if err := rows.Scan(&state, &counter); err != nil {
			t.Fatal(err)
		}
		if w := want[state]; (w == nil) != (counter == nil) || w != nil && *w != *counter {
			t.Errorf("%s ticket counter = %v", state, counter)
		}
	}
	var publicNames string
	if err := pool.QueryRow(ctx, `SELECT public_names FROM queue WHERE id = $1`, queueID).Scan(&publicNames); err != nil {
		t.Fatal(err)
	}
	if publicNames != "none" {
		t.Fatalf("public_names = %q", publicNames)
	}
}
