package metrics_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	lockCount = "queue_lock_wait_seconds_count"
	lockSum   = "queue_lock_wait_seconds_sum"
	maxConns  = 3
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

func databases(t *testing.T) (plain, traced *pgxpool.Pool) {
	t.Helper()
	plain = pgtest.New(t)
	traced, err := postgresql.NewPool(t.Context(), config.DBConfig{DSN: plain.Config().ConnString(), MaxConns: maxConns})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(traced.Close)
	return plain, traced
}

func insertQueue(t *testing.T, pool *pgxpool.Pool) (queueID, ticketID int64) {
	t.Helper()
	ctx := t.Context()
	err := pool.QueryRow(ctx, `
		WITH u AS (
			INSERT INTO app_user (id, email, display_name)
			VALUES (gen_random_uuid(), 'host@example.com', 'Host')
			RETURNING id
		)
		INSERT INTO queue (slug, name, time_zone, created_by)
		SELECT 'lockslug0001', 'Lock', 'UTC', id FROM u
		RETURNING id`).Scan(&queueID)
	if err != nil {
		t.Fatal(err)
	}
	err = pool.QueryRow(ctx, `
		INSERT INTO ticket (queue_id, number_epoch, number, display_name, order_key, token_key, token_hash)
		VALUES ($1, 1, 1, 'Joiner', 1, gen_random_uuid(), decode(repeat('01', 32), 'hex'))
		RETURNING id`, queueID).Scan(&ticketID)
	if err != nil {
		t.Fatal(err)
	}
	return queueID, ticketID
}

func holdQueue(t *testing.T, pool *pgxpool.Pool, queueID int64) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := tx.Exec(t.Context(), "SELECT id FROM queue WHERE id = $1 FOR UPDATE", queueID); err != nil {
		t.Fatal(err)
	}
	return tx
}

func waitForBlockedQuery(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var blocked bool
		err := pool.QueryRow(t.Context(), `
			SELECT EXISTS (
				SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'
			)`).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no query waited for the lock")
}

func TestQueueLockWaitIsMeasured(t *testing.T) {
	plain, traced := databases(t)
	queueID, ticketID := insertQueue(t, plain)
	store := postgresql.NewStore(traced)

	queries := map[string]func(context.Context, repo.Querier) error{
		"LockQueueForJoin": func(ctx context.Context, q repo.Querier) error {
			_, err := q.LockQueueForJoin(ctx, queueID)
			return err
		},
		"LockTicketQueue": func(ctx context.Context, q repo.Querier) error {
			_, err := q.LockTicketQueue(ctx, ticketID)
			return err
		},
	}
	for name, lock := range queries {
		t.Run(name, func(t *testing.T) {
			holder := holdQueue(t, plain, queueID)
			_, before := scrape(t)

			ctx := t.Context()
			done := make(chan error, 1)
			go func() {
				done <- store.InTx(ctx, func(q repo.Querier) error { return lock(ctx, q) })
			}()
			waitForBlockedQuery(t, plain)
			time.Sleep(210 * time.Millisecond)
			if err := holder.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}

			_, after := scrape(t)
			assertIncrease(t, before, after, lockCount, 1)
			if got := after[lockSum] - before[lockSum]; got < 0.2 {
				t.Errorf("%s rose by %v, want at least 0.2", lockSum, got)
			}
			for _, le := range []string{"0.005", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2", "+Inf"} {
				series := `queue_lock_wait_seconds_bucket{le="` + le + `"}`
				if _, ok := after[series]; !ok {
					t.Errorf("metrics lack %s", series)
				}
			}
		})
	}
}

func TestQueueLockTimeoutIsMeasured(t *testing.T) {
	plain, traced := databases(t)
	queueID, _ := insertQueue(t, plain)
	holdQueue(t, plain, queueID)

	tx, err := traced.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), "SET LOCAL lock_timeout = '200ms'"); err != nil {
		t.Fatal(err)
	}
	_, before := scrape(t)
	_, err = repo.New(tx).LockQueueForJoin(t.Context(), queueID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "55P03" {
		t.Fatalf("error = %v, want a lock timeout", err)
	}
	_, after := scrape(t)

	assertIncrease(t, before, after, lockCount, 1)
	if got := after[lockSum] - before[lockSum]; got < 0.1 {
		t.Errorf("%s rose by %v, want at least 0.1", lockSum, got)
	}
}

func TestOtherQueriesAreNotLockWaits(t *testing.T) {
	_, traced := databases(t)
	_, before := scrape(t)
	if _, err := repo.New(traced).GetUserByEmail(t.Context(), "nobody@example.com"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("error = %v, want no rows", err)
	}
	if _, err := traced.Exec(t.Context(), "-- name: LockQueueForJoinAll :one\nSELECT 1"); err != nil {
		t.Fatal(err)
	}
	_, after := scrape(t)
	assertIncrease(t, before, after, lockCount, 0)
}

func TestLockTracerLeavesOtherQueriesAlone(t *testing.T) {
	ctx := t.Context()
	for _, sql := range []string{
		"-- name: GetUserByEmail :one\nSELECT 1",
		"-- name: LockQueueForJoinAll :one\nSELECT 1",
		"SELECT 1",
		"",
	} {
		data := pgx.TraceQueryStartData{SQL: sql}
		if got := (metrics.LockTracer{}).TraceQueryStart(ctx, nil, data); got != ctx {
			t.Errorf("context changed for %q", sql)
		}
		allocs := testing.AllocsPerRun(100, func() {
			c := metrics.LockTracer{}.TraceQueryStart(ctx, nil, data)
			metrics.LockTracer{}.TraceQueryEnd(c, nil, pgx.TraceQueryEndData{})
		})
		if allocs != 0 {
			t.Errorf("%q allocates %v times", sql, allocs)
		}
	}
}

func TestLockQueriesExist(t *testing.T) {
	files, err := filepath.Glob("../db/postgresql/queries/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no query files found: %v", err)
	}
	queueTable := regexp.MustCompile(`(?:FROM|JOIN) queue\b(?: (?:AS )?(\w+))?`)
	rowLock := regexp.MustCompile(`FOR (?:NO KEY )?UPDATE\b(?: OF (\w+(?: ?, ?\w+)*))?`)

	var names, locking []string
	for _, file := range files {
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, block := range strings.Split(string(content), "-- name: ")[1:] {
			fields := strings.Fields(block)
			name, sql := fields[0], strings.Join(fields, " ")
			names = append(names, name)

			aliases := []string{"queue"}
			tables := queueTable.FindAllStringSubmatch(sql, -1)
			for _, m := range tables {
				aliases = append(aliases, m[1])
			}
			for _, m := range rowLock.FindAllStringSubmatch(sql, -1) {
				locked := strings.FieldsFunc(m[1], func(r rune) bool { return r == ',' || r == ' ' })
				if len(tables) > 0 && (len(locked) == 0 || slices.ContainsFunc(locked, func(a string) bool { return slices.Contains(aliases, a) })) {
					locking = append(locking, name)
					break
				}
			}
		}
	}

	for _, name := range metrics.LockQueries {
		if !slices.Contains(names, name) {
			t.Errorf("lock query %s is not in the query files", name)
		} else if !slices.Contains(locking, name) {
			t.Errorf("lock query %s does not lock a queue row", name)
		}
	}
	for _, name := range locking {
		if !slices.Contains(metrics.LockQueries, name) {
			t.Errorf("%s locks a queue row but is not measured", name)
		}
	}
}

func TestPoolMetrics(t *testing.T) {
	_, pool := databases(t)
	scrapes := 0
	registry := prometheus.NewRegistry()
	registry.MustRegister(metrics.NewPoolCollector(func() *pgxpool.Stat {
		scrapes++
		return pool.Stat()
	}))
	handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
	gather := func() map[string]float64 {
		t.Helper()
		calls := scrapes
		_, values := scrapeHandler(t, handler)
		if scrapes != calls+1 {
			t.Errorf("one scrape read the pool %d times", scrapes-calls)
		}
		return values
	}
	assertValues := func(values, want map[string]float64) {
		t.Helper()
		for series, value := range want {
			if got, ok := values[series]; !ok || got != value {
				t.Errorf("%s = %v (present: %v), want %v", series, got, ok, value)
			}
		}
	}
	acquire := func() *pgxpool.Conn {
		t.Helper()
		conn, err := pool.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}

	held := acquire()
	assertValues(gather(), map[string]float64{
		`db_pool_connections{state="in_use"}`: 1,
		`db_pool_connections{state="idle"}`:   0,
		`db_pool_max_connections`:             maxConns,
	})

	others := []*pgxpool.Conn{acquire(), acquire()}
	before := gather()
	waited := make(chan error, 1)
	go func(ctx context.Context) {
		conn, err := pool.Acquire(ctx)
		if err == nil {
			conn.Release()
		}
		waited <- err
	}(t.Context())
	time.Sleep(200 * time.Millisecond)
	held.Release()
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	for _, conn := range others {
		conn.Release()
	}

	after := gather()
	stat := pool.Stat()
	assertValues(after, map[string]float64{
		`db_pool_connections{state="in_use"}`: 0,
		`db_pool_connections{state="idle"}`:   maxConns,
		`db_pool_waits_total`:                 float64(stat.EmptyAcquireCount()),
		`db_pool_wait_seconds_total`:          stat.EmptyAcquireWaitTime().Seconds(),
	})
	assertIncrease(t, before, after, "db_pool_waits_total", 1)
	if got := after["db_pool_wait_seconds_total"] - before["db_pool_wait_seconds_total"]; got <= 0 {
		t.Errorf("db_pool_wait_seconds_total rose by %v, want more than 0", got)
	}
}
