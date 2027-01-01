package postgresql_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

const (
	beforeCounters    = 20261221105234
	beforeHistory     = 20261221111858
	beforePhone       = 20261223064553
	beforeTokenKey    = 20261223135247
	beforeTVView      = 20261224082051
	beforeWaitDisplay = 20261227120204
	beforeJoinAccess  = 20261228075846
)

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

func TestHistoryBackfill(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(ctx, beforeHistory); err != nil {
		t.Fatal(err)
	}
	var queueID int64
	if err := pool.QueryRow(ctx, `INSERT INTO queue (slug, name) VALUES ('histtest0001', 'Q') RETURNING id`).Scan(&queueID); err != nil {
		t.Fatal(err)
	}
	var first, second, counter string
	if err := pool.QueryRow(ctx, `INSERT INTO app_user (id, email, display_name) VALUES (gen_random_uuid(), 'a@example.test', 'Ann') RETURNING id`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO app_user (id, email, display_name) VALUES (gen_random_uuid(), 'b@example.test', 'Bob') RETURNING id`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO counter (queue_id, position, name) VALUES ($1, 1, 'Counter 1') RETURNING id::text`, queueID).Scan(&counter); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, called_at, ended_at, counter_id)
VALUES
    ($1, 1, 1, 'A', decode(repeat('01', 32), 'hex'), 'served', 1, '2026-12-10 09:20Z', '2026-12-10 09:30Z', $2::bigint),
    ($1, 1, 2, 'B', decode(repeat('02', 32), 'hex'), 'left', 2, NULL, '2026-12-10 09:40Z', NULL),
    ($1, 1, 3, 'C', decode(repeat('03', 32), 'hex'), 'called', 3, '2026-12-10 09:50Z', NULL, $2::bigint)`, queueID, counter); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO queue_event (queue_id, version, type, actor_type, actor_user_id, ticket_id, at)
SELECT $1, v, type, 'user', actor::uuid, (SELECT id FROM ticket WHERE queue_id = $1 AND number = n), at::timestamptz
FROM (VALUES
    (1, 'ticket_called', $2, 1, '2026-12-10 09:10Z'),
    (2, 'ticket_called', $2, 1, '2026-12-10 09:20Z'),
    (3, 'ticket_served', $2, 1, '2026-12-10 09:25Z'),
    (4, 'action_undone', $2, 1, '2026-12-10 09:26Z'),
    (5, 'ticket_served', $3, 1, '2026-12-10 09:30Z')
) AS e (v, type, actor, n, at)`, queueID, first, second); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `SELECT number, first_called_at, ended_by::text FROM ticket WHERE queue_id = $1 ORDER BY number`, queueID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type got struct {
		first *time.Time
		by    *string
	}
	out := map[int32]got{}
	for rows.Next() {
		var n int32
		var g got
		if err := rows.Scan(&n, &g.first, &g.by); err != nil {
			t.Fatal(err)
		}
		out[n] = g
	}
	want := func(s string) time.Time {
		v, _ := time.Parse(time.RFC3339, s)
		return v
	}
	if g := out[1]; g.first == nil || !g.first.Equal(want("2026-12-10T09:10:00Z")) || g.by == nil || *g.by != second {
		t.Errorf("served ticket = %v %v", g.first, g.by)
	}
	if g := out[2]; g.first != nil || g.by != nil {
		t.Errorf("left ticket = %v %v", g.first, g.by)
	}
	if g := out[3]; g.first == nil || !g.first.Equal(want("2026-12-10T09:50:00Z")) || g.by != nil {
		t.Errorf("called ticket = %v %v", g.first, g.by)
	}
	var perms int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM role_permission WHERE permission = 'queue.view_history'`).Scan(&perms); err != nil || perms != 2 {
		t.Fatalf("view_history grants = %d, %v", perms, err)
	}
}

func TestPhoneWithoutLinkTokenDownKeepsPhones(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
WITH q AS (INSERT INTO queue (slug, name) VALUES ('phonetest001', 'Q') RETURNING id)
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key, phone)
SELECT q.id, 1, n, 'A', sha256(n::text::bytea), n, CASE WHEN n < 3 THEN '+8801712345678' END FROM q, generate_series(1, 3) n`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE ticket SET link_token_hash = sha256('x') WHERE phone IS NULL`); err == nil {
		t.Fatal("a link token without a phone was accepted")
	}
	if _, err := provider.DownTo(ctx, beforePhone); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	var phones int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ticket WHERE phone = '+8801712345678'`).Scan(&phones); err != nil || phones != 2 {
		t.Fatalf("phones = %d, %v", phones, err)
	}
}

func TestTokenKeyBackfill(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(ctx, beforeTokenKey); err != nil {
		t.Fatal(err)
	}
	var first, second int64
	if err := pool.QueryRow(ctx, `INSERT INTO queue (slug, name) VALUES ('keytest00001', 'Q') RETURNING id`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO queue (slug, name) VALUES ('keytest00002', 'Q') RETURNING id`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key, joined_at)
VALUES
    ($1, 1, 1, 'join', sha256('1'), 1, '2026-12-10 09:00Z'),
    ($2, 1, 1, 'walk-in', sha256('2'), 1, '2026-12-10 09:00Z'),
    ($1, 1, 2, 'purged', sha256('3'), 2, '2026-12-10 09:05Z'),
    ($1, 1, 3, 'other scope', sha256('4'), 3, '2026-12-10 09:10Z')`, first, second); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO idempotency_record (scope, key, request_hash, response_status, created_at)
VALUES
    ('join:' || $1::bigint, '00000000-0000-4000-8000-000000000001', sha256('r'), 201, '2026-12-10 09:00Z'),
    ('walkin:' || $2::bigint, '00000000-0000-4000-8000-000000000002', sha256('r'), 201, '2026-12-10 09:00Z'),
    ('join:' || $1::bigint, '00000000-0000-4000-8000-000000000003', sha256('r'), 201, '2026-12-10 09:06Z'),
    ('join:' || $2::bigint, '00000000-0000-4000-8000-000000000004', sha256('r'), 201, '2026-12-10 09:10Z'),
    ('queue:' || $1::bigint, '00000000-0000-4000-8000-000000000005', sha256('r'), 200, '2026-12-10 09:10Z')`, first, second); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `SELECT display_name, coalesce(token_key::text, '') FROM ticket`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var name, key string
		if err := rows.Scan(&name, &key); err != nil {
			t.Fatal(err)
		}
		got[name] = key
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"join":        "00000000-0000-4000-8000-000000000001",
		"walk-in":     "00000000-0000-4000-8000-000000000002",
		"purged":      "",
		"other scope": "",
	} {
		if key, ok := got[name]; !ok || key != want {
			t.Errorf("%s ticket key = %q, want %q", name, key, want)
		}
	}
}

func TestTVViewMigration(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	columns := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'queue' AND column_name = 'tv_view'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := columns(); n != 1 {
		t.Fatalf("tv_view columns after up = %d", n)
	}
	if _, err := provider.DownTo(ctx, beforeTVView); err != nil {
		t.Fatal(err)
	}
	if n := columns(); n != 0 {
		t.Fatalf("tv_view columns after down = %d", n)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('tvviewtest01', 'Old')`); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('tvviewtest02', 'New')`); err != nil {
		t.Fatal(err)
	}
	var queues int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM queue WHERE tv_view = 'counters'`).Scan(&queues); err != nil || queues != 2 {
		t.Fatalf("queues on counters = %d, %v", queues, err)
	}
}

func TestWaitDisplayMigration(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	columns := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'queue' AND column_name = 'wait_display'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := columns(); n != 1 {
		t.Fatalf("wait_display columns after up = %d", n)
	}
	if _, err := provider.DownTo(ctx, beforeWaitDisplay); err != nil {
		t.Fatal(err)
	}
	if n := columns(); n != 0 {
		t.Fatalf("wait_display columns after down = %d", n)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('waitdisplay1', 'Old')`); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('waitdisplay2', 'New')`); err != nil {
		t.Fatal(err)
	}
	var queues int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM queue WHERE wait_display = 'range'`).Scan(&queues); err != nil || queues != 2 {
		t.Fatalf("queues on range = %d, %v", queues, err)
	}
}

func TestJoinAccessMigration(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	columns := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'queue' AND column_name = 'join_access'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := columns(); n != 1 {
		t.Fatalf("join_access columns after up = %d", n)
	}
	if _, err := provider.DownTo(ctx, beforeJoinAccess); err != nil {
		t.Fatal(err)
	}
	if n := columns(); n != 0 {
		t.Fatalf("join_access columns after down = %d", n)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('joinaccess01', 'Old')`); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue (slug, name) VALUES ('joinaccess02', 'New')`); err != nil {
		t.Fatal(err)
	}
	var queues int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM queue WHERE join_access = 'anyone'`).Scan(&queues); err != nil || queues != 2 {
		t.Fatalf("queues open to anyone = %d, %v", queues, err)
	}
}
