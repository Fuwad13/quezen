package ticket

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const testAppURL = "https://app.example.test"

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	router http.Handler
	logs   *observer.ObservedLogs
	slugs  atomic.Int64
}

func newEnv(t *testing.T) *env {
	t.Helper()
	return newEnvWithLimits(t, nil)
}

func newEnvWithLimits(t *testing.T, limiter *ratelimiter.Limiter) *env {
	t.Helper()
	pool := pgtest.New(t)
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core).Sugar()
	h := NewHandler(NewService(postgresql.NewStore(pool), testAppURL+"/", testSecret()), logger, limiter).
		WithAuth(fakeAuth(pool, false), fakeAuth(pool, true))
	r := chi.NewRouter()
	r.Use(httpx.RequestLogger(logger, ticketPath))
	r.Route("/api/v1", h.Routes)
	return &env{t: t, pool: pool, router: r, logs: logs}
}

func (e *env) queue(cap int32) repo.Queue {
	e.t.Helper()
	params := repo.CreateQueueParams{
		Slug:               fmt.Sprintf("tq%010d", e.slugs.Add(1)),
		Name:               "Counter",
		NearFrontThreshold: 3,
		DefaultServiceMin:  5,
		TimeZone:           "UTC",
		NumberDigits:       1,
		PublicNames:        "none",
		TvView:             "counters",
		WaitDisplay:        "range",
		JoinAccess:         "anyone",
	}
	if cap > 0 {
		params.Cap = pgtype.Int4{Int32: cap, Valid: true}
	}
	row, err := repo.New(e.pool).CreateQueue(context.Background(), params)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := repo.New(e.pool).CreateCounters(context.Background(), repo.CreateCountersParams{QueueID: row.ID, FromPosition: 1, ToPosition: 1}); err != nil {
		e.t.Fatal(err)
	}
	return row
}

func (e *env) setState(id int64, state access.QueueState) {
	e.t.Helper()
	if _, err := repo.New(e.pool).SetQueueState(context.Background(), repo.SetQueueStateParams{ID: id, State: state}); err != nil {
		e.t.Fatal(err)
	}
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func (r result) json(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		t.Fatalf("decode %q: %v", r.body, err)
	}
}

func (r result) problem(t *testing.T) httpx.Problem {
	t.Helper()
	if ct := r.header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json (status %d, body %s)", ct, r.status, r.body)
	}
	var p httpx.Problem
	r.json(t, &p)
	return p
}

func (e *env) do(method, path, key string, body any) result {
	e.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case nil:
	case string:
		raw = []byte(b)
	default:
		var err error
		if raw, err = json.Marshal(b); err != nil {
			e.t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(raw))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *env) join(slug, key string, body any) result {
	return e.do(http.MethodPost, "/public/queues/"+slug+"/tickets", key, body)
}

func (e *env) joined(slug, name string) joinResponse {
	e.t.Helper()
	res := e.join(slug, uuid.NewString(), map[string]any{"display_name": name})
	if res.status != http.StatusCreated {
		e.t.Fatalf("join status = %d, body %s", res.status, res.body)
	}
	var out joinResponse
	res.json(e.t, &out)
	return out
}

func (e *env) public(slug string) publicQueue {
	e.t.Helper()
	res := e.do(http.MethodGet, "/public/queues/"+slug, "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("public status = %d, body %s", res.status, res.body)
	}
	var out publicQueue
	res.json(e.t, &out)
	return out
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func minutes(p *int32) int32 {
	if p == nil {
		return -1
	}
	return *p
}

func TestPublicViewAndJoin(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)

	before := e.public(q.Slug)
	if before.Version != 1 || before.Slug != q.Slug || before.Name != "Counter" || before.Description != nil ||
		before.State != access.QueueOpen || !before.AcceptsJoins || before.BlockedReason != nil ||
		before.WaitingCount != 0 || before.EWT.Status != ewtNext || before.EWT.Minutes != nil ||
		before.Channels.WebPush || before.Channels.SMS || before.PhoneVisibility != phoneFull {
		t.Fatalf("public view before = %+v", before)
	}

	res := e.join(q.Slug, uuid.NewString(), map[string]any{"display_name": "  Rahim  "})
	if res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var got joinResponse
	res.json(t, &got)
	if loc := res.header.Get("Location"); loc != "/api/v1/tickets/"+got.Token {
		t.Errorf("Location = %q, want /api/v1/tickets/%s", loc, got.Token)
	}
	if len(got.Token) != tokenLen || got.StatusURL != testAppURL+"/t/"+got.Token || got.Version != 2 {
		t.Errorf("token %q status_url %q version %d", got.Token, got.StatusURL, got.Version)
	}
	tk := got.Ticket
	if tk.Ref != ticketRef(hashToken(got.Token)) || tk.Number != 1 || tk.State != stateWaiting ||
		minutes(tk.Position) != 1 || minutes(tk.PeopleAhead) != 0 || tk.EWT.Status != ewtNext ||
		tk.CalledAt != nil || tk.EndedAt != nil || !tk.NotificationsOn || tk.HasPhone {
		t.Errorf("ticket = %+v", tk)
	}
	if got.Queue.Slug != q.Slug || got.Queue.Name != "Counter" || got.Queue.State != access.QueueOpen {
		t.Errorf("queue = %+v", got.Queue)
	}
	if time.Since(got.ServerTime) > time.Minute || got.ServerTime.Location() != time.UTC {
		t.Errorf("server_time = %v", got.ServerTime)
	}
	var name string
	if err := e.pool.QueryRow(context.Background(), `SELECT display_name FROM ticket WHERE queue_id = $1`, q.ID).Scan(&name); err != nil || name != "Rahim" {
		t.Errorf("stored name %q, %v", name, err)
	}

	after := e.public(q.Slug)
	if after.Version != 2 || after.WaitingCount != 1 || after.EWT.Status != ewtEstimate || minutes(after.EWT.Minutes) != 5 {
		t.Errorf("public view after = %+v (minutes %d)", after, minutes(after.EWT.Minutes))
	}
	if strings.Contains(string(e.do(http.MethodGet, "/public/queues/"+q.Slug, "", nil).body), "Rahim") {
		t.Error("public view shows a joiner's name")
	}
}

func TestJoinsNumberAndOrderTickets(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)

	for i, name := range []string{"A", "B", "C"} {
		got := e.joined(q.Slug, name)
		n := int32(i)
		if got.Ticket.Number != n+1 || minutes(got.Ticket.Position) != n+1 || minutes(got.Ticket.PeopleAhead) != n || got.Version != int64(i+2) {
			t.Errorf("join %d: %+v version %d", i+1, got.Ticket, got.Version)
		}
		wantEWT := map[int]int32{0: -1, 1: 5, 2: 10}[i]
		if minutes(got.Ticket.EWT.Minutes) != wantEWT {
			t.Errorf("join %d: ewt %+v (minutes %d), want %d", i+1, got.Ticket.EWT, minutes(got.Ticket.EWT.Minutes), wantEWT)
		}
	}

	rows, err := e.pool.Query(context.Background(), `
SELECT e.version, e.type, e.actor_type, e.actor_user_id IS NULL, e.payload->>'number', t.number, t.order_key
FROM queue_event e JOIN ticket t ON t.id = e.ticket_id
WHERE e.queue_id = $1 ORDER BY e.version`, q.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n int
	for rows.Next() {
		var version int64
		var kind, actor, payloadNumber string
		var noUser bool
		var number int32
		var orderKey int64
		if err := rows.Scan(&version, &kind, &actor, &noUser, &payloadNumber, &number, &orderKey); err != nil {
			t.Fatal(err)
		}
		n++
		if version != int64(n+1) || kind != "ticket_joined" || actor != "joiner" || !noUser ||
			payloadNumber != fmt.Sprint(n) || number != int32(n) || orderKey != int64(n*orderKeyStep) {
			t.Errorf("event %d: version %d %s %s user-free %v payload %s ticket %d order %d", n, version, kind, actor, noUser, payloadNumber, number, orderKey)
		}
	}
	if n != 3 {
		t.Errorf("events = %d, want 3", n)
	}
}

func TestJoinRetryReplaysTheSameTicket(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	key := uuid.NewString()
	body := map[string]any{"display_name": "Rahim"}

	first := e.join(q.Slug, key, body)
	if first.status != http.StatusCreated {
		t.Fatalf("first status = %d, body %s", first.status, first.body)
	}
	var a joinResponse
	first.json(t, &a)

	e.joined(q.Slug, "Karim")
	e.setState(q.ID, access.QueuePaused)

	again := e.join(q.Slug, key, body)
	if again.status != http.StatusOK {
		t.Fatalf("retry status = %d, body %s", again.status, again.body)
	}
	var b joinResponse
	again.json(t, &b)
	if b.Token != a.Token || b.Ticket.Ref != a.Ticket.Ref || b.Ticket.Number != 1 || b.Version != 4 ||
		b.Queue.State != access.QueuePaused || b.Ticket.EWT.Status != ewtPaused {
		t.Errorf("retry = %+v, first token %s", b, a.Token)
	}
	if loc := again.header.Get("Location"); loc != "/api/v1/tickets/"+a.Token {
		t.Errorf("retry Location = %q", loc)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID); n != 2 {
		t.Errorf("tickets = %d, want 2", n)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, q.ID); n != 2 {
		t.Errorf("events = %d, want 2", n)
	}

	reused := e.join(q.Slug, key, map[string]any{"display_name": "Someone else"})
	if reused.status != http.StatusUnprocessableEntity || reused.problem(t).Code != "idempotency_key_reused" {
		t.Errorf("other body: status %d body %s", reused.status, reused.body)
	}
	if loc := reused.header.Get("Location"); loc != "" {
		t.Errorf("refused join sent Location %q", loc)
	}
}

func TestConcurrentRetriesMakeOneTicket(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	key := uuid.NewString()

	var wg sync.WaitGroup
	tokens := make([]string, 8)
	statuses := make([]int, 8)
	for i := range tokens {
		wg.Go(func() {
			res := e.join(q.Slug, key, map[string]any{"display_name": "Rahim"})
			statuses[i] = res.status
			var out joinResponse
			_ = json.Unmarshal(res.body, &out)
			tokens[i] = out.Token
		})
	}
	wg.Wait()

	created := 0
	for i, s := range statuses {
		if s == http.StatusCreated {
			created++
		} else if s != http.StatusOK {
			t.Errorf("join %d: status %d", i, s)
		}
		if tokens[i] != tokens[0] {
			t.Errorf("join %d: token %q, want %q", i, tokens[i], tokens[0])
		}
	}
	if created != 1 {
		t.Errorf("201 answers = %d, want 1", created)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID); n != 1 {
		t.Errorf("tickets = %d, want 1", n)
	}
}

func TestJoinRefusedByQueueState(t *testing.T) {
	e := newEnv(t)

	paused := e.queue(0)
	e.setState(paused.ID, access.QueuePaused)
	closed := e.queue(0)
	e.setState(closed.ID, access.QueueClosed)
	deleted := e.queue(0)
	if _, err := repo.New(e.pool).SoftDeleteQueue(context.Background(), deleted.ID); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name   string
		slug   string
		status int
		code   string
	}{
		{"paused", paused.Slug, http.StatusConflict, "queue_paused"},
		{"closed", closed.Slug, http.StatusConflict, "queue_closed"},
		{"deleted", deleted.Slug, http.StatusGone, "queue_deleted"},
		{"unknown", "nosuchqueue0", http.StatusNotFound, "not_found"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res := e.join(tt.slug, uuid.NewString(), map[string]any{"display_name": "Rahim"})
			if res.status != tt.status || res.problem(t).Code != tt.code {
				t.Errorf("join: status %d body %s", res.status, res.body)
			}
			if n := e.count(`SELECT count(*) FROM ticket`); n != 0 {
				t.Errorf("tickets = %d, want 0", n)
			}
		})
	}

	p := e.public(paused.Slug)
	if p.AcceptsJoins || p.BlockedReason == nil || *p.BlockedReason != blockedPaused || p.EWT.Status != ewtPaused {
		t.Errorf("paused view = %+v", p)
	}
	c := e.public(closed.Slug)
	if c.AcceptsJoins || c.BlockedReason == nil || *c.BlockedReason != blockedClosed || c.EWT.Status != ewtNone {
		t.Errorf("closed view = %+v", c)
	}
	for slug, want := range map[string]string{deleted.Slug: "queue_deleted", "nosuchqueue0": "not_found"} {
		res := e.do(http.MethodGet, "/public/queues/"+slug, "", nil)
		if res.problem(t).Code != want {
			t.Errorf("GET %s: status %d body %s", slug, res.status, res.body)
		}
	}
}

func TestCapHoldsUnderConcurrentJoins(t *testing.T) {
	e := newEnv(t)
	q := e.queue(2)

	var wg sync.WaitGroup
	results := make([]result, 10)
	for i := range results {
		wg.Go(func() {
			results[i] = e.join(q.Slug, uuid.NewString(), map[string]any{"display_name": fmt.Sprintf("Guest %d", i)})
		})
	}
	wg.Wait()

	created, full := 0, 0
	for _, res := range results {
		switch {
		case res.status == http.StatusCreated:
			created++
		case res.status == http.StatusConflict && res.problem(t).Code == "queue_full":
			full++
		default:
			t.Errorf("unexpected status %d body %s", res.status, res.body)
		}
	}
	if created != 2 || full != 8 {
		t.Errorf("created %d, full %d; want 2 and 8", created, full)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID); n != 2 {
		t.Errorf("tickets = %d, want 2", n)
	}
	if v := e.public(q.Slug); v.AcceptsJoins || v.BlockedReason == nil || *v.BlockedReason != blockedFull || v.Version != 3 {
		t.Errorf("full view = %+v", v)
	}
}

func TestJoinValidation(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)

	for _, tt := range []struct {
		name    string
		key     string
		body    any
		status  int
		code    string
		pointer string
	}{
		{"blank name", uuid.NewString(), map[string]any{"display_name": "   "}, 422, "validation_failed", "/display_name"},
		{"missing name", uuid.NewString(), map[string]any{}, 422, "validation_failed", "/display_name"},
		{"41 characters", uuid.NewString(), map[string]any{"display_name": strings.Repeat("a", 41)}, 422, "validation_failed", "/display_name"},
		{"phone", uuid.NewString(), map[string]any{"display_name": "Rahim", "phone": "+8801712345678"}, 422, "sms_not_enabled", ""},
		{"unknown field", uuid.NewString(), map[string]any{"display_name": "Rahim", "email": "a@b.c"}, 422, "validation_failed", "/email"},
		{"malformed", uuid.NewString(), `{"display_name":`, 400, "malformed_request", ""},
		{"no key", "", map[string]any{"display_name": "Rahim"}, 400, "idempotency_key_required", ""},
		{"bad key", "not-a-uuid", map[string]any{"display_name": "Rahim"}, 400, "idempotency_key_required", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res := e.join(q.Slug, tt.key, tt.body)
			p := res.problem(t)
			if res.status != tt.status || p.Code != tt.code {
				t.Fatalf("status %d body %s", res.status, res.body)
			}
			if tt.pointer != "" && (len(p.Errors) != 1 || p.Errors[0].Pointer != tt.pointer) {
				t.Errorf("errors = %+v", p.Errors)
			}
		})
	}

	for _, body := range []map[string]any{
		{"display_name": strings.Repeat("ঝ", 40)},
		{"display_name": "Rahim", "phone": nil},
		{"display_name": "Rahim", "phone": ""},
	} {
		if res := e.join(q.Slug, uuid.NewString(), body); res.status != http.StatusCreated {
			t.Errorf("%v: status %d body %s", body, res.status, res.body)
		}
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE phone IS NOT NULL`); n != 0 {
		t.Errorf("tickets with a phone = %d", n)
	}
}

func joinRule(name ratelimiter.Name, scope ratelimiter.Scope, limit int) ratelimiter.Settings {
	return ratelimiter.Settings{
		{Name: name, Scope: scope}: {Limit: limit, Window: time.Hour, Mode: ratelimiter.Enforce},
	}
}

func testLimiter(t *testing.T, store ratelimiter.Store, rules ...ratelimiter.Settings) *ratelimiter.Limiter {
	t.Helper()
	all := ratelimiter.Settings{}
	for _, r := range rules {
		maps.Copy(all, r)
	}
	return ratelimiter.New(all, store, zap.NewNop().Sugar())
}

type countingStore struct {
	ratelimiter.Store
	takes atomic.Int64
}

func (s *countingStore) Take(ctx context.Context, takes []ratelimiter.Take) ([]ratelimiter.Result, error) {
	s.takes.Add(1)
	return s.Store.Take(ctx, takes)
}

func TestJoinRateLimits(t *testing.T) {
	rules := ratelimiter.Defaults()
	total := ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.IP}
	joinQueue := ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP}
	perQueue := rules[joinQueue].Limit
	rules[total] = ratelimiter.Rule{Limit: perQueue + 1, Window: time.Hour, Mode: ratelimiter.Enforce}
	e := newEnvWithLimits(t, testLimiter(t, nil, rules, joinRule(joinQueue.Name, joinQueue.Scope, perQueue)))
	a, b := e.queue(0), e.queue(0)

	for i := range perQueue {
		if res := e.join(a.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"}); res.status != http.StatusCreated {
			t.Fatalf("join %d: status %d body %s", i+1, res.status, res.body)
		}
	}
	over := e.join(a.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"})
	if over.status != http.StatusTooManyRequests || over.problem(t).Code != "rate_limited" || over.header.Get("Retry-After") == "" {
		t.Fatalf("join past the queue limit: status %d retry-after %q body %s", over.status, over.header.Get("Retry-After"), over.body)
	}

	if res := e.join(b.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"}); res.status != http.StatusCreated {
		t.Fatalf("other queue: status %d body %s", res.status, res.body)
	}
	hourly := e.join(b.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"})
	if hourly.status != http.StatusTooManyRequests || hourly.header.Get("Retry-After") == "" {
		t.Fatalf("past the hourly limit: status %d body %s", hourly.status, hourly.body)
	}
	if n := e.count(`SELECT count(*) FROM ticket`); n != perQueue+1 {
		t.Errorf("tickets = %d, want %d", n, perQueue+1)
	}
	if res := e.do(http.MethodGet, "/public/queues/"+a.Slug, "", nil); res.status != http.StatusOK {
		t.Errorf("public view limited too: status %d", res.status)
	}
}

func TestRefusedJoinUsesNoOtherQuota(t *testing.T) {
	store := ratelimiter.NewMemoryStore()
	e := newEnvWithLimits(t, testLimiter(t, store,
		joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 2),
		joinRule(ratelimiter.JoinTotal, ratelimiter.IP, 1),
	))
	a, b := e.queue(0), e.queue(0)
	e.joined(a.Slug, "Guest")
	if res := e.join(b.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"}); res.status != http.StatusTooManyRequests {
		t.Fatalf("join past the total limit: status %d body %s", res.status, res.body)
	}

	ip, _, err := net.SplitHostPort(httptest.NewRequest(http.MethodGet, "/", nil).RemoteAddr)
	if err != nil {
		t.Fatal(err)
	}
	takeOne := func(slug string) ratelimiter.Result {
		t.Helper()
		got, err := store.Take(t.Context(), []ratelimiter.Take{{Key: "join_queue:ip:2:" + ip + "|" + slug, Limit: 2, Window: time.Hour, Enforce: true}})
		if err != nil {
			t.Fatal(err)
		}
		return got[0]
	}
	if got := takeOne(a.Slug); !got.OK || got.Remaining != 0 {
		t.Fatalf("join_queue quota of the joined queue = %+v, want one join used", got)
	}
	if got := takeOne(b.Slug); !got.OK || got.Remaining != 1 {
		t.Errorf("join_queue quota of the refused queue = %+v, want it unused", got)
	}
}

func TestRetriedJoinCountsAgainstTheLimit(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil, joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 2)))
	q := e.queue(0)
	key, body := uuid.NewString(), map[string]any{"display_name": "Guest"}

	for i, want := range []int{http.StatusCreated, http.StatusOK, http.StatusTooManyRequests} {
		if res := e.join(q.Slug, key, body); res.status != want {
			t.Fatalf("attempt %d with one key: status %d body %s, want %d", i+1, res.status, res.body, want)
		}
	}
	if n := e.count(`SELECT count(*) FROM ticket`); n != 1 {
		t.Errorf("tickets = %d, want 1", n)
	}
}

func TestInvalidJoinUsesNoQuota(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil, joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 1)))
	q := e.queue(0)
	res := e.join(q.Slug, uuid.NewString(), map[string]any{"display_name": " "})
	if res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "validation_failed" {
		t.Fatalf("blank name: status %d body %s", res.status, res.body)
	}
	e.joined(q.Slug, "Guest")
}

func wantRateLimitHeaders(t *testing.T, res result, policy, state string) {
	t.Helper()
	if got := res.header.Get("RateLimit-Policy"); got != policy {
		t.Errorf("status %d: RateLimit-Policy = %s, want %s", res.status, got, policy)
	}
	if got := res.header.Get("RateLimit"); got != state {
		t.Errorf("status %d: RateLimit = %s, want %s", res.status, got, state)
	}
}

func TestJoinSendsRateLimitHeaders(t *testing.T) {
	guest := map[string]any{"display_name": "Guest"}

	t.Run("first join", func(t *testing.T) {
		e := newEnvWithLimits(t, testLimiter(t, nil, ratelimiter.Defaults()))
		res := e.join(e.queue(0).Slug, uuid.NewString(), guest)
		if res.status != http.StatusCreated {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		wantRateLimitHeaders(t, res, `"join_queue_ip";q=20;w=60`, `"join_queue_ip";r=19;t=3`)
	})

	t.Run("refused", func(t *testing.T) {
		rules := ratelimiter.Defaults()
		rules[ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP}] = ratelimiter.Rule{Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce}
		e := newEnvWithLimits(t, testLimiter(t, nil, rules))
		q := e.queue(0)
		e.joined(q.Slug, "Guest")
		res := e.join(q.Slug, uuid.NewString(), guest)
		if res.status != http.StatusTooManyRequests {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		wantRateLimitHeaders(t, res, `"join_queue_ip";q=1;w=60`, `"join_queue_ip";r=0;t=`+res.header.Get("Retry-After"))
	})

	t.Run("signed in", func(t *testing.T) {
		e := newEnvWithLimits(t, testLimiter(t, nil, ratelimiter.Defaults()))
		res := e.joinAs(e.user("Rahim Mia"), e.queue(0).Slug, uuid.NewString(), map[string]any{})
		if res.status != http.StatusCreated {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		wantRateLimitHeaders(t, res, `"join_queue_user";q=5;w=60`, `"join_queue_user";r=4;t=12`)
	})

	t.Run("every answer after the check", func(t *testing.T) {
		rules := ratelimiter.Defaults()
		rules[ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP}] = ratelimiter.Rule{Limit: 20, Window: time.Hour, Mode: ratelimiter.Enforce}
		e := newEnvWithLimits(t, testLimiter(t, nil, rules))
		q := e.queue(1)
		key := uuid.NewString()
		const policy = `"join_queue_ip";q=20;w=3600`
		for _, want := range []struct {
			key    string
			status int
			state  string
		}{
			{key, http.StatusCreated, `"join_queue_ip";r=19;t=`},
			{key, http.StatusOK, `"join_queue_ip";r=18;t=`},
			{uuid.NewString(), http.StatusConflict, `"join_queue_ip";r=17;t=`},
		} {
			res := e.join(q.Slug, want.key, guest)
			if res.status != want.status {
				t.Fatalf("status %d body %s, want %d", res.status, res.body, want.status)
			}
			if got := res.header.Get("RateLimit-Policy"); got != policy {
				t.Errorf("status %d: RateLimit-Policy = %s, want %s", res.status, got, policy)
			}
			if got := res.header.Get("RateLimit"); !strings.HasPrefix(got, want.state) {
				t.Errorf("status %d: RateLimit = %s, want %s...", res.status, got, want.state)
			}
		}
	})

	t.Run("deleted queue", func(t *testing.T) {
		e := newEnvWithLimits(t, testLimiter(t, nil, ratelimiter.Defaults()))
		q := e.queue(0)
		if _, err := repo.New(e.pool).SoftDeleteQueue(context.Background(), q.ID); err != nil {
			t.Fatal(err)
		}
		res := e.join(q.Slug, uuid.NewString(), guest)
		if res.status != http.StatusGone {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		wantRateLimitHeaders(t, res, `"join_queue_ip";q=20;w=60`, `"join_queue_ip";r=19;t=3`)
	})

	t.Run("answers before the check", func(t *testing.T) {
		e := newEnvWithLimits(t, testLimiter(t, nil, ratelimiter.Defaults()))
		q := e.queue(0)
		for _, tt := range []struct {
			res    result
			status int
		}{
			{e.join(q.Slug, "", guest), http.StatusBadRequest},
			{e.join(q.Slug, uuid.NewString(), map[string]any{"display_name": " "}), http.StatusUnprocessableEntity},
			{e.join("short", uuid.NewString(), guest), http.StatusNotFound},
		} {
			if tt.res.status != tt.status {
				t.Fatalf("status %d body %s, want %d", tt.res.status, tt.res.body, tt.status)
			}
			wantRateLimitHeaders(t, tt.res, "", "")
		}
	})

	t.Run("no join limit enforced", func(t *testing.T) {
		withMode := func(mode ratelimiter.Mode) *ratelimiter.Limiter {
			rules := ratelimiter.Defaults()
			for id, rule := range rules {
				rule.Mode = mode
				rules[id] = rule
			}
			return testLimiter(t, nil, rules)
		}
		for _, limiter := range []*ratelimiter.Limiter{nil, withMode(ratelimiter.Off), withMode(ratelimiter.Report)} {
			e := newEnvWithLimits(t, limiter)
			res := e.joinAs(e.user("Rahim Mia"), e.queue(0).Slug, uuid.NewString(), map[string]any{})
			if res.status != http.StatusCreated {
				t.Fatalf("status %d body %s", res.status, res.body)
			}
			wantRateLimitHeaders(t, res, "", "")
		}
	})
}

func TestJoinCountsAnIPv6SubnetAsOneClient(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil, joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 1)))
	path := "/public/queues/" + e.queue(0).Slug + "/tickets"
	for _, attempt := range []struct {
		ip     string
		status int
	}{
		{"[2001:db8:1:2:aaaa::1]", http.StatusCreated},
		{"[2001:db8:1:2:bbbb::9]", http.StatusTooManyRequests},
		{"[2001:db8:1:3::1]", http.StatusCreated},
	} {
		res := e.doAs(caller{ip: attempt.ip}, http.MethodPost, path, uuid.NewString(), map[string]any{"display_name": "Guest"})
		if res.status != attempt.status {
			t.Errorf("%s: status %d body %s, want %d", attempt.ip, res.status, res.body, attempt.status)
		}
	}
}

func TestJoinWithAMalformedSlug(t *testing.T) {
	store := &countingStore{Store: ratelimiter.NewMemoryStore()}
	e := newEnvWithLimits(t, testLimiter(t, store, ratelimiter.Defaults()))
	for _, slug := range []string{"short", "tq00000000001", "tq000000000-", "tq00000000%C3%A9"} {
		res := e.join(slug, uuid.NewString(), map[string]any{"display_name": "Guest"})
		if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("slug %q: status %d body %s", slug, res.status, res.body)
		}
	}
	if n := store.takes.Load(); n != 0 {
		t.Errorf("limiter store called %d times, want 0", n)
	}
	e.join("nosuchqueue0", uuid.NewString(), map[string]any{"display_name": "Guest"})
	if n := store.takes.Load(); n != 1 {
		t.Errorf("limiter store called %d times for a well formed slug, want 1", n)
	}
}

func TestTokenAndSecretStayPrivate(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	key := uuid.NewString()
	res := e.join(q.Slug, key, map[string]any{"display_name": "Rahim"})
	var got joinResponse
	res.json(t, &got)
	e.join(q.Slug, key, map[string]any{"display_name": "Rahim"})
	e.join("nosuchqueue0", uuid.NewString(), map[string]any{"display_name": "Rahim"})

	secret := testSecret()
	for _, s := range []string{base64.StdEncoding.EncodeToString(secret), hex.EncodeToString(secret)} {
		if strings.Contains(string(res.body), s) {
			t.Error("response contains the secret")
		}
	}

	if e.logs.Len() == 0 {
		t.Fatal("no log entries captured")
	}
	for _, entry := range e.logs.All() {
		line := entry.Message + fmt.Sprint(entry.ContextMap())
		if strings.Contains(line, got.Token) {
			t.Errorf("log entry contains the token: %s", line)
		}
	}

	var stored int
	if err := e.pool.QueryRow(context.Background(), `
SELECT count(*) FROM idempotency_record
WHERE scope = $1 AND response_body IS NULL AND response_status = 201`, fmt.Sprintf("join:%d", q.ID)).Scan(&stored); err != nil || stored != 1 {
		t.Errorf("join record without a body = %d, %v", stored, err)
	}
	if n := e.count(`SELECT count(*) FROM idempotency_record WHERE response_body::text LIKE '%' || $1 || '%'`, got.Token); n != 0 {
		t.Errorf("records holding the token = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE payload::text LIKE '%' || $1 || '%'`, got.Token); n != 0 {
		t.Errorf("events holding the token = %d", n)
	}
}

func TestBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t)
	q := e.queue(0)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
		t.Fatal(err)
	}

	res := e.join(q.Slug, uuid.NewString(), map[string]any{"display_name": "Rahim"})
	if res.status != http.StatusServiceUnavailable || res.header.Get("Retry-After") != "1" || res.problem(t).Code != "queue_busy" {
		t.Fatalf("status %d retry-after %q body %s", res.status, res.header.Get("Retry-After"), res.body)
	}
}
