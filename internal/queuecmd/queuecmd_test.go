package queuecmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type fixture struct {
	pool     *pgxpool.Pool
	user     uuid.UUID
	queue    repo.Queue
	ticketID int64
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	ctx := context.Background()
	pool := pgtest.New(t)
	q := repo.New(pool)
	user := uuid.Must(uuid.NewV7())
	if _, err := q.CreateUser(ctx, repo.CreateUserParams{ID: user, Email: user.String() + "@example.test", DisplayName: "Host"}); err != nil {
		t.Fatal(err)
	}
	row, err := q.CreateQueue(ctx, repo.CreateQueueParams{
		Slug:               "cmdtest00001",
		Name:               "Q",
		NearFrontThreshold: 3,
		DefaultServiceMin:  5,
		TimeZone:           "UTC",
		NumberDigits:       1,
		PublicNames:        "none",
		TvView:             "counters",
		WaitDisplay:        "range",
		JoinAccess:         "anyone",
		CreatedBy:          &user,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.CreateCounters(ctx, repo.CreateCountersParams{QueueID: row.ID, FromPosition: 1, ToPosition: 1}); err != nil {
		t.Fatal(err)
	}
	var ticketID int64
	if err := pool.QueryRow(ctx, `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key)
VALUES ($1, 1, 1, 'Guest', $2, 1024)
RETURNING id`, row.ID, make([]byte, 32)).Scan(&ticketID); err != nil {
		t.Fatal(err)
	}
	return fixture{pool: pool, user: user, queue: row, ticketID: ticketID}
}

type storedEvent struct {
	version     int64
	kind        string
	actorType   string
	actorUserID *uuid.UUID
	ticketID    *int64
	payload     string
}

func (f fixture) events(t *testing.T) []storedEvent {
	t.Helper()
	rows, err := f.pool.Query(context.Background(), `
SELECT version, type, actor_type, actor_user_id, ticket_id, payload::text
FROM queue_event WHERE queue_id = $1 ORDER BY version`, f.queue.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedEvent
	for rows.Next() {
		var e storedEvent
		if err := rows.Scan(&e.version, &e.kind, &e.actorType, &e.actorUserID, &e.ticketID, &e.payload); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func (f fixture) run(t *testing.T, scope string, idem Idempotency, e Event) (Response, int) {
	t.Helper()
	calls := 0
	resp, err := Run(context.Background(), postgresql.NewStore(f.pool), scope, idem, func(q repo.Querier) (int, any, error) {
		calls++
		row, err := q.BumpQueueVersion(context.Background(), f.queue.ID)
		if err != nil {
			return 0, nil, err
		}
		if err := InsertEvent(context.Background(), q, row.ID, row.Version, e); err != nil {
			return 0, nil, err
		}
		return http.StatusCreated, map[string]int64{"version": row.Version}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp, calls
}

func TestJoinerEventNamesTicket(t *testing.T) {
	f := newFixture(t)
	idem := Idempotency{Key: uuid.New(), RequestHash: hash("join")}
	scope := fmt.Sprintf("join:%d", f.queue.ID)
	resp, _ := f.run(t, scope, idem, Event{
		Type:     "ticket_joined",
		Actor:    JoinerActor(),
		TicketID: &f.ticketID,
		Payload:  map[string]int{"number": 1},
	})
	if resp.Status != http.StatusCreated || string(resp.Body) != `{"version":2}` {
		t.Fatalf("response %d %s", resp.Status, resp.Body)
	}
	events := f.events(t)
	if len(events) != 1 {
		t.Fatalf("events = %+v", events)
	}
	got := events[0]
	if got.version != 2 || got.kind != "ticket_joined" || got.actorType != "joiner" || got.actorUserID != nil {
		t.Errorf("event %+v", got)
	}
	if got.ticketID == nil || *got.ticketID != f.ticketID {
		t.Errorf("ticket_id = %v, want %d", got.ticketID, f.ticketID)
	}
	if got.payload != `{"number": 1}` {
		t.Errorf("payload = %s", got.payload)
	}

	replay, calls := f.run(t, scope, idem, Event{Type: "ticket_joined", Actor: JoinerActor(), TicketID: &f.ticketID})
	var body struct {
		Version int64 `json:"version"`
	}
	if err := json.Unmarshal(replay.Body, &body); err != nil {
		t.Fatalf("decode replay %q: %v", replay.Body, err)
	}
	if calls != 0 || replay.Status != http.StatusCreated || body.Version != 2 {
		t.Errorf("replay %d %s after %d calls", replay.Status, replay.Body, calls)
	}
	if n := len(f.events(t)); n != 1 {
		t.Errorf("events after replay = %d, want 1", n)
	}
}

func TestUserEventNamesUser(t *testing.T) {
	f := newFixture(t)
	f.run(t, UserScope(f.user), Idempotency{Key: uuid.New(), RequestHash: hash("pause")}, Event{Type: "queue_paused", Actor: UserActor(f.user)})
	events := f.events(t)
	if len(events) != 1 {
		t.Fatalf("events = %+v", events)
	}
	got := events[0]
	if got.actorType != "user" || got.actorUserID == nil || *got.actorUserID != f.user || got.ticketID != nil || got.payload != "{}" {
		t.Errorf("event %+v", got)
	}
}

func TestJoinerEventCannotNameUser(t *testing.T) {
	f := newFixture(t)
	_, err := f.pool.Exec(context.Background(), `
INSERT INTO queue_event (queue_id, version, type, actor_type, actor_user_id)
VALUES ($1, 2, 'ticket_joined', 'joiner', $2)`, f.queue.ID, f.user)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "queue_event_actor_user" {
		t.Fatalf("err = %v, want queue_event_actor_user violation", err)
	}
}

func hash(s string) []byte {
	sum := sha256.Sum256([]byte(s))
	return sum[:]
}

func TestBumpQueueVersionSkipsDeletedQueue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	q := repo.New(f.pool)
	if _, err := q.SoftDeleteQueue(ctx, f.queue.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := q.BumpQueueVersion(ctx, f.queue.ID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("err = %v, want no rows", err)
	}
}

func (f fixture) version(t *testing.T) int64 {
	t.Helper()
	var v int64
	if err := f.pool.QueryRow(context.Background(), `SELECT version FROM queue WHERE id = $1`, f.queue.ID).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func (f fixture) bump(ctx context.Context, q repo.Querier) (repo.Queue, error) {
	if _, err := q.LockQueueByTokenHash(ctx, make([]byte, 32)); err != nil {
		return repo.Queue{}, err
	}
	return q.BumpQueueVersion(ctx, f.queue.ID)
}

func TestRunLockedCommitsWithoutRecord(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	resp, err := RunLocked(ctx, postgresql.NewStore(f.pool), func(q repo.Querier) (int, any, error) {
		row, err := f.bump(ctx, q)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, map[string]int64{"version": row.Version}, nil
	})
	if err != nil || resp.Status != http.StatusOK || string(resp.Body) != `{"version":2}` {
		t.Fatalf("response %d %s, err %v", resp.Status, resp.Body, err)
	}
	if v := f.version(t); v != 2 {
		t.Errorf("version = %d, want 2", v)
	}
	var records int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM idempotency_record`).Scan(&records); err != nil || records != 0 {
		t.Errorf("idempotency records = %d, %v", records, err)
	}
}

func TestRunLockedRollsBackOnError(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	_, err := RunLocked(ctx, postgresql.NewStore(f.pool), func(q repo.Querier) (int, any, error) {
		if _, err := f.bump(ctx, q); err != nil {
			return 0, nil, err
		}
		return 0, nil, ErrNotFound
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if v := f.version(t); v != 1 {
		t.Errorf("version = %d after a failed command, want 1", v)
	}
}

func TestRunLockedAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	f := newFixture(t)
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, f.queue.ID); err != nil {
		t.Fatal(err)
	}

	_, err = RunLocked(ctx, postgresql.NewStore(f.pool), func(q repo.Querier) (int, any, error) {
		_, err := f.bump(ctx, q)
		return http.StatusOK, nil, err
	})
	if !errors.Is(err, ErrQueueBusy) {
		t.Fatalf("err = %v, want ErrQueueBusy", err)
	}
}

func listen(t *testing.T, f fixture) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(context.Background(), f.pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if _, err := conn.Exec(context.Background(), "LISTEN queue_changed"); err != nil {
		t.Fatal(err)
	}
	return conn
}

func notified(t *testing.T, conn *pgx.Conn) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	n, err := conn.WaitForNotification(ctx)
	if err != nil {
		return ""
	}
	return n.Payload
}

func TestCommandsNotifyAfterCommit(t *testing.T) {
	f := newFixture(t)
	conn := listen(t, f)
	ctx := context.Background()
	event := Event{Type: "queue_paused", Actor: UserActor(f.user)}
	bump := func(q repo.Querier) (int, any, error) {
		row, err := q.BumpQueueVersion(ctx, f.queue.ID)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, nil, InsertEvent(ctx, q, row.ID, row.Version, event)
	}
	want := func(version int64) string { return fmt.Sprintf("%d:%d", f.queue.ID, version) }

	idem := Idempotency{Key: uuid.New(), RequestHash: make([]byte, 32)}
	if _, err := Run(ctx, postgresql.NewStore(f.pool), "s", idem, bump); err != nil {
		t.Fatal(err)
	}
	if got := notified(t, conn); got != want(f.queue.Version+1) {
		t.Fatalf("Run notified %q, want %q", got, want(f.queue.Version+1))
	}
	if _, err := Run(ctx, postgresql.NewStore(f.pool), "s", idem, bump); err != nil {
		t.Fatal(err)
	}
	if got := notified(t, conn); got != "" {
		t.Fatalf("a replay notified %q", got)
	}

	replay := func(q repo.Querier) (int, any, error) { return http.StatusOK, nil, nil }
	unstored := Idempotency{Key: uuid.New(), RequestHash: make([]byte, 32)}
	if _, err := RunUnstored(ctx, postgresql.NewStore(f.pool), "s", unstored, bump, replay); err != nil {
		t.Fatal(err)
	}
	if got := notified(t, conn); got != want(f.queue.Version+2) {
		t.Fatalf("RunUnstored notified %q, want %q", got, want(f.queue.Version+2))
	}
	if _, err := RunUnstored(ctx, postgresql.NewStore(f.pool), "s", unstored, bump, replay); err != nil {
		t.Fatal(err)
	}
	if got := notified(t, conn); got != "" {
		t.Fatalf("an unstored replay notified %q", got)
	}

	if _, err := RunLocked(ctx, postgresql.NewStore(f.pool), bump); err != nil {
		t.Fatal(err)
	}
	if got := notified(t, conn); got != want(f.queue.Version+3) {
		t.Fatalf("RunLocked notified %q, want %q", got, want(f.queue.Version+3))
	}

	failing := func(q repo.Querier) (int, any, error) {
		if _, _, err := bump(q); err != nil {
			return 0, nil, err
		}
		return 0, nil, ErrNotFound
	}
	if _, err := RunLocked(ctx, postgresql.NewStore(f.pool), failing); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
	if got := notified(t, conn); got != "" {
		t.Fatalf("a rolled-back command notified %q", got)
	}
}
