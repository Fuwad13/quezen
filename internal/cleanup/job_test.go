package cleanup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

const retentionDays = 7

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	job  *Job
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := pgtest.New(t)
	return &env{t: t, pool: pool, job: NewJob(postgresql.NewStore(pool), retentionDays, zap.NewNop().Sugar())}
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.t.Context(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) id(sql string, args ...any) int64 {
	e.t.Helper()
	var id int64
	if err := e.pool.QueryRow(e.t.Context(), sql, args...).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) names(sql string) []string {
	e.t.Helper()
	var out []string
	if err := e.pool.QueryRow(e.t.Context(), sql).Scan(&out); err != nil {
		e.t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

func (e *env) run() Removed {
	e.t.Helper()
	removed, err := e.job.RunOnce(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	return removed
}

func (e *env) answer(scope, age string) {
	e.t.Helper()
	e.exec(`INSERT INTO idempotency_record (scope, key, request_hash, response_status, created_at) VALUES ($1, $2, sha256('r'), 200, now() - $3::text::interval)`, scope, uuid.New(), age)
}

func (e *env) user() uuid.UUID {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	e.exec(`INSERT INTO app_user (id, email, display_name) VALUES ($1, $2, 'Tester')`, id, id.String()+"@example.test")
	return id
}

func (e *env) session(userID uuid.UUID, agent, expiresIn string, revoked bool) int64 {
	e.t.Helper()
	id := e.id(`INSERT INTO auth_session (user_id, user_agent, created_at, expires_at, revoked_at, revoke_reason) VALUES ($1, $2, now() - interval '40 days', now() + $3::text::interval, CASE WHEN $4::boolean THEN now() - interval '20 days' END, CASE WHEN $4::boolean THEN 'sign_out' END) RETURNING id`, userID, agent, expiresIn, revoked)
	for _, used := range []bool{true, false} {
		e.exec(`INSERT INTO refresh_token (session_id, token_hash, issued_at, expires_at, used_at) SELECT id, sha256($2::text::bytea), created_at, expires_at, CASE WHEN $3::boolean THEN created_at END FROM auth_session WHERE id = $1`, id, uuid.NewString(), used)
	}
	return id
}

func (e *env) queue(slug, deletedAgo string) int64 {
	e.t.Helper()
	state := "open"
	if deletedAgo != "" {
		state = "closed"
	}
	return e.id(`INSERT INTO queue (slug, name, state, deleted_at) VALUES ($1, 'Queue', $2, now() - nullif($3::text, '')::interval) RETURNING id`, slug, state, deletedAgo)
}

func (e *env) ticket(queueID int64, token, endedAgo string) int64 {
	e.t.Helper()
	state := "waiting"
	if endedAgo != "" {
		state = "cancelled"
	}
	return e.id(`INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, joined_at, ended_at)
SELECT $1, 1, n, 'Guest', sha256($2::text::bytea), $3, n * 1024, now() - interval '60 days', now() - nullif($4::text, '')::interval
FROM (SELECT count(*) + 1 AS n FROM ticket WHERE queue_id = $1) c RETURNING id`, queueID, token, state, endedAgo)
}

func (e *env) subscription(ticketID int64, name string) {
	e.t.Helper()
	e.exec(`INSERT INTO push_subscription (ticket_id, endpoint, p256dh, auth) VALUES ($1, 'https://push.example.test/' || $2::text, decode(repeat('04', 65), 'hex'), decode(repeat('01', 16), 'hex'))`, ticketID, name)
}

func TestIdempotencyRecordsGoAfter24Hours(t *testing.T) {
	e := newEnv(t)
	e.answer("fresh", "0")
	e.answer("nearly", "23 hours 59 minutes")
	e.answer("old", "24 hours 1 minute")
	e.answer("older", "30 days")

	if got := e.run(); got != (Removed{IdempotencyRecords: 2}) {
		t.Fatalf("removed = %+v", got)
	}
	if got := e.names(`SELECT array_agg(scope) FROM idempotency_record`); !slices.Equal(got, []string{"fresh", "nearly"}) {
		t.Fatalf("kept = %v", got)
	}
}

func TestSessionsGoOnlyOnceTheyExpire(t *testing.T) {
	e := newEnv(t)
	user := e.user()
	e.session(user, "live", "1 minute", false)
	e.session(user, "revoked", "1 minute", true)
	e.session(user, "expired", "-1 minute", false)
	e.session(user, "expired revoked", "-1 minute", true)

	if got := e.run(); got != (Removed{Sessions: 2}) {
		t.Fatalf("removed = %+v", got)
	}
	if got := e.names(`SELECT array_agg(user_agent) FROM auth_session`); !slices.Equal(got, []string{"live", "revoked"}) {
		t.Fatalf("kept = %v", got)
	}
	if n := e.id(`SELECT count(*) FROM refresh_token WHERE used_at IS NOT NULL`); n != 2 {
		t.Fatalf("used refresh tokens kept = %d, want 2", n)
	}
	if n := e.id(`SELECT count(*) FROM refresh_token`); n != 4 {
		t.Fatalf("refresh tokens kept = %d, want 4", n)
	}
}

func TestPushSubscriptionsGoSevenDaysAfterTheTicketEnds(t *testing.T) {
	e := newEnv(t)
	q := e.queue("aaaaaaaaaaaa", "")
	for name, ended := range map[string]string{"waiting": "", "recent": "6 days 23 hours", "old": "7 days 1 minute"} {
		e.subscription(e.ticket(q, name, ended), name)
	}

	if got := e.run(); got != (Removed{PushSubscriptions: 1}) {
		t.Fatalf("removed = %+v", got)
	}
	want := []string{"https://push.example.test/recent", "https://push.example.test/waiting"}
	if got := e.names(`SELECT array_agg(endpoint) FROM push_subscription`); !slices.Equal(got, want) {
		t.Fatalf("kept = %v", got)
	}
	if n := e.id(`SELECT count(*) FROM ticket`); n != 3 {
		t.Fatalf("tickets kept = %d, want 3", n)
	}
}

func problem(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		return "200"
	}
	var refused *queuecmd.Error
	if !errors.As(err, &refused) {
		t.Fatal(err)
	}
	return fmt.Sprintf("%d %s", refused.Status, refused.Code)
}

func TestDeletedQueuesArePurgedAfterTheRetentionPeriod(t *testing.T) {
	e := newEnv(t)
	tickets := ticket.NewService(postgresql.NewStore(e.pool), "https://app.example.test", make([]byte, 32))
	queues := []struct{ slug, deletedAgo, before, after string }{
		{"liveliveaaaa", "", "200", "200"},
		{"recentrecent", "6 days 23 hours", "410 queue_deleted", "410 queue_deleted"},
		{"oldoldoldold", "7 days 1 minute", "410 queue_deleted", "404 not_found"},
	}
	token := func(slug string) string { return strings.Repeat("a", 10) + slug }
	host := e.user()
	for _, q := range queues {
		id := e.queue(q.slug, q.deletedAgo)
		ended := e.ticket(id, token(q.slug), "8 days")
		e.exec(`INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, 'host')`, id, host)
		e.exec(`INSERT INTO queue_event (queue_id, version, type, actor_type, ticket_id, payload) VALUES ($1, 1, 'ticket_joined', 'joiner', $2, '{}')`, id, ended)
	}
	check := func(when string, want func(i int) string) {
		t.Helper()
		for i, q := range queues {
			_, err := tickets.Ticket(t.Context(), token(q.slug))
			if got := problem(t, err); got != want(i) {
				t.Errorf("%s: ticket of %s = %s, want %s", when, q.slug, got, want(i))
			}
			_, err = tickets.PublicQueue(t.Context(), q.slug)
			if got := problem(t, err); got != want(i) {
				t.Errorf("%s: queue %s = %s, want %s", when, q.slug, got, want(i))
			}
		}
	}

	check("before", func(i int) string { return queues[i].before })
	if got := e.run(); got != (Removed{Queues: 1}) {
		t.Fatalf("removed = %+v", got)
	}
	check("after", func(i int) string { return queues[i].after })
	for _, table := range []string{"queue", "ticket", "queue_event", "queue_member"} {
		if n := e.id(`SELECT count(*) FROM ` + table); n != 2 {
			t.Errorf("%s rows kept = %d, want 2", table, n)
		}
	}
}

func TestRetentionPeriodIsConfigurable(t *testing.T) {
	e := newEnv(t)
	e.queue("fourfourfour", "4 days")
	e.job = NewJob(postgresql.NewStore(e.pool), 5, zap.NewNop().Sugar())
	if got := e.run(); got != (Removed{}) {
		t.Fatalf("removed with 5 days = %+v", got)
	}
	e.job = NewJob(postgresql.NewStore(e.pool), 3, zap.NewNop().Sugar())
	if got := e.run(); got != (Removed{Queues: 1}) {
		t.Fatalf("removed with 3 days = %+v", got)
	}
}

func TestEveryBatchIsRemoved(t *testing.T) {
	e := newEnv(t)
	e.job.batch = 2
	user, q := e.user(), e.queue("aaaaaaaaaaaa", "")
	for i := range 5 {
		e.answer(fmt.Sprintf("old %d", i), "2 days")
		e.session(user, "expired", "-1 day", false)
		name := fmt.Sprintf("old %d", i)
		e.subscription(e.ticket(q, name, "8 days"), fmt.Sprint(i))
		e.queue(fmt.Sprintf("oldoldoldol%d", i), "8 days")
	}
	if got := e.run(); got != (Removed{IdempotencyRecords: 5, Sessions: 5, PushSubscriptions: 5, Queues: 5}) {
		t.Fatalf("removed = %+v", got)
	}
}

type failingStore struct {
	postgresql.Store
	badQueue int64
}

func (s failingStore) InTx(ctx context.Context, fn func(q repo.Querier) error) error {
	return s.Store.InTx(ctx, func(q repo.Querier) error { return fn(failingQuerier{Querier: q, badQueue: s.badQueue}) })
}

type failingQuerier struct {
	repo.Querier
	badQueue int64
}

var errStep = errors.New("step failed")

func (q failingQuerier) DeleteOldIdempotencyRecords(context.Context, int32) (int64, error) {
	return 0, errStep
}

func (q failingQuerier) PurgeQueue(ctx context.Context, arg repo.PurgeQueueParams) (int64, error) {
	if arg.ID == q.badQueue {
		return 0, errStep
	}
	return q.Querier.PurgeQueue(ctx, arg)
}

func TestAFailureDoesNotStopTheRest(t *testing.T) {
	e := newEnv(t)
	e.answer("old", "2 days")
	e.session(e.user(), "expired", "-1 day", false)
	bad := e.queue("badbadbadbad", "9 days")
	e.queue("oldoldoldold", "8 days")
	e.job = NewJob(failingStore{Store: postgresql.NewStore(e.pool), badQueue: bad}, retentionDays, zap.NewNop().Sugar())

	removed, err := e.job.RunOnce(t.Context())
	if removed != (Removed{Sessions: 1, Queues: 1}) {
		t.Fatalf("removed = %+v", removed)
	}
	if !errors.Is(err, errStep) || !strings.Contains(err.Error(), "delete idempotency records") || !strings.Contains(err.Error(), fmt.Sprintf("purge queue %d", bad)) {
		t.Fatalf("error = %v", err)
	}
}

func TestRowsLockedElsewhereAreSkipped(t *testing.T) {
	e := newEnv(t)
	e.answer("locked", "3 days")
	e.answer("free", "2 days")
	tx, err := e.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM idempotency_record WHERE scope = 'locked' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	if got := e.run(); got != (Removed{IdempotencyRecords: 1}) {
		t.Fatalf("removed = %+v", got)
	}
}

func TestRunCleansAtStartAndStops(t *testing.T) {
	e := newEnv(t)
	e.answer("old", "2 days")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		e.job.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for e.id(`SELECT count(*) FROM idempotency_record`) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("nothing was cleaned at start")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("job did not stop")
	}
}
