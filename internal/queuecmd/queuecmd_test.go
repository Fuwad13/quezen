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
		CreatedBy:          &user,
	})
	if err != nil {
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
	resp, err := Run(context.Background(), f.pool, scope, idem, func(q *repo.Queries) (int, any, error) {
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
