package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

const testAppURL = "https://app.example.test"

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	router http.Handler
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := pgtest.New(t)
	requireUser := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, err := uuid.Parse(r.Header.Get("X-Test-User"))
			if err != nil {
				_ = httpx.WriteProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
				return
			}
			p := auth.Principal{User: repo.AppUser{ID: id}}
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), p)))
		})
	}
	h := NewHandler(NewService(postgresql.NewStore(pool), testAppURL+"/"), requireUser, httpx.NewValidator(), zap.NewNop().Sugar())
	r := chi.NewRouter()
	r.Route("/api/v1", h.Routes)
	return &env{t: t, pool: pool, router: r}
}

func (e *env) user(name string) uuid.UUID {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	_, err := repo.New(e.pool).CreateUser(context.Background(), repo.CreateUserParams{
		ID:          id,
		Email:       fmt.Sprintf("%s-%s@example.test", name, id.String()[:8]),
		DisplayName: name,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) addMember(queueID int64, userID uuid.UUID, role access.QueueRole) {
	e.t.Helper()
	if err := repo.New(e.pool).AddQueueMember(context.Background(), repo.AddQueueMemberParams{
		QueueID: queueID, UserID: userID, Role: role,
	}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) addTicket(queueID int64, n int, state string) {
	e.t.Helper()
	token := make([]byte, 32)
	copy(token, fmt.Sprintf("q%d-t%d", queueID, n))
	_, err := e.pool.Exec(context.Background(), `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, called_at, counter_id)
VALUES ($1, 1, $2, 'Guest', $3, $4, $5, CASE WHEN $4 = 'called' THEN now() END, CASE WHEN $4 = 'called' THEN (SELECT c.id FROM counter c WHERE c.queue_id = $1 AND c.position = 1 AND c.removed_at IS NULL) END)`,
		queueID, n, token, state, n*1000)
	if err != nil {
		e.t.Fatal(err)
	}
}

type call struct {
	method string
	path   string
	user   uuid.UUID
	key    string
	body   any
	header map[string]string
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
		t.Fatalf("Content-Type = %q, want application/problem+json (body %s)", ct, r.body)
	}
	var p httpx.Problem
	r.json(t, &p)
	return p
}

func (e *env) do(c call) result {
	e.t.Helper()
	var body []byte
	switch b := c.body.(type) {
	case nil:
	case string:
		body = []byte(b)
	default:
		var err error
		if body, err = json.Marshal(b); err != nil {
			e.t.Fatal(err)
		}
	}
	req := httptest.NewRequest(c.method, "/api/v1"+c.path, bytes.NewReader(body))
	req.Header.Set("X-Test-User", c.user.String())
	if c.key != "" {
		req.Header.Set(idempotencyHeader, c.key)
	}
	for k, v := range c.header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func key() string { return uuid.NewString() }

func (e *env) createQueue(user uuid.UUID, body any) View {
	e.t.Helper()
	res := e.do(call{method: http.MethodPost, path: "/queues", user: user, key: key(), body: body})
	if res.status != http.StatusCreated {
		e.t.Fatalf("create status = %d, body %s", res.status, res.body)
	}
	var q View
	res.json(e.t, &q)
	return q
}

func (e *env) command(user uuid.UUID, queueID int64, action string, body any) result {
	return e.do(call{method: http.MethodPost, path: fmt.Sprintf("/queues/%d/%s", queueID, action), user: user, key: key(), body: body})
}

func (e *env) events(queueID int64) []repo.QueueEvent {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT version, type, payload FROM queue_event WHERE queue_id = $1 ORDER BY version`, queueID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []repo.QueueEvent
	for rows.Next() {
		var ev repo.QueueEvent
		if err := rows.Scan(&ev.Version, &ev.Type, &ev.Payload); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func (e *env) ticketStates(queueID int64) map[string]int {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT state, count(*) FROM ticket WHERE queue_id = $1 AND (ended_at IS NOT NULL) = (state IN ('served','no_show','left','removed','cancelled')) GROUP BY state`, queueID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			e.t.Fatal(err)
		}
		out[s] = n
	}
	return out
}

func TestCreateQueueWithDefaults(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")

	res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: map[string]any{"name": "  Main counter  "}})
	if res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var q View
	res.json(t, &q)
	if got, want := res.header.Get("Location"), "/api/v1/queues/"+strconv.FormatInt(q.ID, 10); got != want {
		t.Errorf("Location = %q, want %q", got, want)
	}
	if q.Name != "Main counter" || q.State != access.QueueOpen || q.Version != 1 {
		t.Errorf("queue = %+v", q)
	}
	if q.Description != nil || q.Cap != nil || q.NearFrontThreshold != 3 || q.DefaultServiceMin != 5 || q.TimeZone != "UTC" || !q.ShowFullPhone {
		t.Errorf("defaults = %+v", q)
	}
	if len(q.Slug) != 12 || q.JoinURL != testAppURL+"/q/"+q.Slug {
		t.Errorf("slug %q join_url %q", q.Slug, q.JoinURL)
	}
	if q.NumberingEpoch != 1 || q.NextNumber != 1 {
		t.Errorf("numbering = %d/%d", q.NumberingEpoch, q.NextNumber)
	}
	if q.MyAccess.Role != access.RoleHost || len(q.MyAccess.Permissions) != 10 {
		t.Errorf("my_access = %+v", q.MyAccess)
	}
	var raw map[string]any
	res.json(t, &raw)
	for _, field := range []string{"description", "cap"} {
		if v, ok := raw[field]; !ok || v != nil {
			t.Errorf("%s = %v (present %v), want null", field, v, ok)
		}
	}
	if evs := e.events(q.ID); len(evs) != 1 || evs[0].Type != "queue_created" || evs[0].Version != 1 {
		t.Errorf("events = %+v", evs)
	}
}

func TestCreateQueueWithSettings(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{
		"name": "Clinic", "description": "Walk-ins", "cap": 40, "near_front_threshold": 5,
		"default_service_min": 12, "time_zone": "Asia/Dhaka", "show_full_phone": true,
	})
	if q.Description == nil || *q.Description != "Walk-ins" || q.Cap == nil || *q.Cap != 40 ||
		q.NearFrontThreshold != 5 || q.DefaultServiceMin != 12 || q.TimeZone != "Asia/Dhaka" || !q.ShowFullPhone {
		t.Errorf("queue = %+v", q)
	}
}

func TestCreateQueueValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	cases := []struct {
		name    string
		body    any
		pointer string
		code    string
	}{
		{"missing name", map[string]any{}, "/name", "required"},
		{"blank name", map[string]any{"name": "   "}, "/name", "required"},
		{"long name", map[string]any{"name": string(bytes.Repeat([]byte("a"), 81))}, "/name", "too_long"},
		{"cap too big", map[string]any{"name": "Q", "cap": 501}, "/cap", "out_of_range"},
		{"cap zero", map[string]any{"name": "Q", "cap": 0}, "/cap", "out_of_range"},
		{"threshold", map[string]any{"name": "Q", "near_front_threshold": 21}, "/near_front_threshold", "out_of_range"},
		{"service", map[string]any{"name": "Q", "default_service_min": 0}, "/default_service_min", "out_of_range"},
		{"time zone", map[string]any{"name": "Q", "time_zone": "Mars/Base"}, "/time_zone", "invalid_format"},
		{"local zone", map[string]any{"name": "Q", "time_zone": "Local"}, "/time_zone", "invalid_format"},
		{"unknown field", map[string]any{"name": "Q", "owner": "x"}, "/owner", "unknown_field"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: tc.body})
			if res.status != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, body %s", res.status, res.body)
			}
			p := res.problem(t)
			if p.Code != "validation_failed" || len(p.Errors) == 0 || p.Errors[0].Pointer != tc.pointer || p.Errors[0].Code != tc.code {
				t.Errorf("problem = %+v", p)
			}
		})
	}

	res := e.do(call{method: http.MethodPost, path: "/queues", user: host, body: map[string]any{"name": "Q"}})
	if res.status != http.StatusBadRequest || res.problem(t).Code != "idempotency_key_required" {
		t.Errorf("no key: status %d body %s", res.status, res.body)
	}
	res = e.do(call{method: http.MethodPost, path: "/queues", user: host, key: "not-a-uuid", body: map[string]any{"name": "Q"}})
	if res.status != http.StatusBadRequest || res.problem(t).Code != "idempotency_key_required" {
		t.Errorf("bad key: status %d body %s", res.status, res.body)
	}
	res = e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: "{"})
	if res.status != http.StatusBadRequest || res.problem(t).Code != "malformed_request" {
		t.Errorf("bad json: status %d body %s", res.status, res.body)
	}
}

func TestCreateQueueReplaysRetries(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	k := key()
	first := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: k, body: map[string]any{"name": "Q"}})
	second := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: k, body: map[string]any{"name": "Q"}})
	if first.status != http.StatusCreated || second.status != http.StatusCreated {
		t.Fatalf("statuses %d %d", first.status, second.status)
	}
	var a, b View
	first.json(t, &a)
	second.json(t, &b)
	if a.ID != b.ID || a.Slug != b.Slug || second.header.Get("Location") != first.header.Get("Location") {
		t.Errorf("replay differs: %+v vs %+v", a, b)
	}

	res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: k, body: map[string]any{"name": "Other"}})
	if res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "idempotency_key_reused" {
		t.Errorf("reuse: status %d body %s", res.status, res.body)
	}
	other := e.user("Other")
	res = e.do(call{method: http.MethodPost, path: "/queues", user: other, key: k, body: map[string]any{"name": "Q"}})
	if res.status != http.StatusCreated {
		t.Errorf("same key, other user: status %d", res.status)
	}

	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM queue`).Scan(&n); err != nil || n != 2 {
		t.Errorf("queues = %d (%v), want 2", n, err)
	}
}

func TestConcurrentRetriesCreateOneQueue(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	k := key()
	var wg sync.WaitGroup
	ids := make([]int64, 8)
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: k, body: map[string]any{"name": "Q"}})
			var q View
			if res.status == http.StatusCreated && json.Unmarshal(res.body, &q) == nil {
				ids[i] = q.ID
			}
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id == 0 || id != ids[0] {
			t.Fatalf("ids = %v", ids)
		}
	}
}

func TestHostQueueLimit(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	var last View
	for range 10 {
		last = e.createQueue(host, map[string]any{"name": "Q"})
	}
	res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: map[string]any{"name": "Q"}})
	if res.status != http.StatusConflict || res.problem(t).Code != "host_queue_limit" {
		t.Fatalf("status %d body %s", res.status, res.body)
	}

	other := e.user("Other")
	e.createQueue(other, map[string]any{"name": "Theirs"})
	e.addMember(e.createQueue(other, map[string]any{"name": "Shared"}).ID, host, "manager")
	res = e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: map[string]any{"name": "Q"}})
	if res.status != http.StatusConflict {
		t.Fatalf("membership as manager must not free a slot: %d", res.status)
	}

	if res := e.do(call{method: http.MethodDelete, path: fmt.Sprintf("/queues/%d", last.ID), user: host, key: key()}); res.status != http.StatusNoContent {
		t.Fatalf("delete status %d", res.status)
	}
	e.createQueue(host, map[string]any{"name": "Q"})
}

func TestListQueues(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	other := e.user("Other")
	a := e.createQueue(host, map[string]any{"name": "A"})
	b := e.createQueue(host, map[string]any{"name": "B"})
	theirs := e.createQueue(other, map[string]any{"name": "Theirs"})
	e.addMember(theirs.ID, host, "staff")
	e.createQueue(other, map[string]any{"name": "Private"})
	e.addTicket(a.ID, 1, "waiting")
	e.addTicket(a.ID, 2, "called")
	e.addTicket(a.ID, 3, "waiting")
	if _, err := e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'served', ended_at = now() WHERE queue_id = $1 AND number = 3`, a.ID); err != nil {
		t.Fatal(err)
	}

	var page queueSummaryPage
	res := e.do(call{method: http.MethodGet, path: "/queues?limit=2", user: host})
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	res.json(t, &page)
	if len(page.Items) != 2 || page.Items[0].ID != theirs.ID || page.Items[0].MyRole != "staff" || page.Items[1].ID != b.ID || page.NextCursor == nil {
		t.Fatalf("page 1 = %+v", page)
	}

	res = e.do(call{method: http.MethodGet, path: "/queues?limit=2&cursor=" + *page.NextCursor, user: host})
	page = queueSummaryPage{}
	res.json(t, &page)
	if len(page.Items) != 1 || page.Items[0].ID != a.ID || page.Items[0].ActiveCount != 2 || page.Items[0].MyRole != access.RoleHost || page.NextCursor != nil {
		t.Fatalf("page 2 = %+v", page)
	}
	var raw map[string]any
	res.json(t, &raw)
	if v, ok := raw["next_cursor"]; !ok || v != nil {
		t.Errorf("next_cursor = %v, want null", v)
	}

	if res := e.do(call{method: http.MethodDelete, path: fmt.Sprintf("/queues/%d", b.ID), user: host, key: key()}); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	page = queueSummaryPage{}
	e.do(call{method: http.MethodGet, path: "/queues", user: host}).json(t, &page)
	if len(page.Items) != 2 {
		t.Errorf("after delete = %+v", page)
	}

	empty := e.user("Empty")
	res = e.do(call{method: http.MethodGet, path: "/queues", user: empty})
	if string(bytes.TrimSpace(res.body)) != `{"items":[],"next_cursor":null}` {
		t.Errorf("empty list = %s", res.body)
	}

	for _, q := range []string{"limit=0", "limit=201", "limit=x", "cursor=nope"} {
		res := e.do(call{method: http.MethodGet, path: "/queues?" + q, user: host})
		if res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "validation_failed" {
			t.Errorf("%s: status %d body %s", q, res.status, res.body)
		}
	}
}

func TestGetQueue(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	staff := e.user("Staff")
	stranger := e.user("Stranger")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, staff, "staff")
	path := fmt.Sprintf("/queues/%d", q.ID)

	res := e.do(call{method: http.MethodGet, path: path, user: staff})
	if res.status != http.StatusOK || res.header.Get("ETag") != "" {
		t.Fatalf("status %d etag %q", res.status, res.header.Get("ETag"))
	}
	var got View
	res.json(t, &got)
	if got.MyAccess.Role != "staff" || fmt.Sprint(got.MyAccess.Permissions) != "[queue.view ticket.operate ticket.view_phone]" {
		t.Errorf("staff my_access = %+v", got.MyAccess)
	}

	for name, c := range map[string]call{
		"stranger":   {method: http.MethodGet, path: path, user: stranger},
		"missing":    {method: http.MethodGet, path: "/queues/999999", user: host},
		"not an id":  {method: http.MethodGet, path: "/queues/abc", user: host},
		"zero":       {method: http.MethodGet, path: "/queues/0", user: host},
		"stranger 2": {method: http.MethodPost, path: path + "/pause", user: stranger, key: key()},
	} {
		res := e.do(c)
		if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("%s: status %d body %s", name, res.status, res.body)
		}
	}
}

func TestStateTransitions(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})

	steps := []struct {
		action string
		body   any
		status int
		state  access.QueueState
	}{
		{"resume", nil, http.StatusConflict, access.QueueOpen},
		{"reopen", nil, http.StatusConflict, access.QueueOpen},
		{"pause", nil, http.StatusOK, access.QueuePaused},
		{"pause", nil, http.StatusConflict, access.QueuePaused},
		{"resume", nil, http.StatusOK, access.QueueOpen},
		{"pause", nil, http.StatusOK, access.QueuePaused},
		{"close", map[string]any{"active_tickets": "keep_serving"}, http.StatusOK, access.QueueClosed},
		{"close", map[string]any{"active_tickets": "keep_serving"}, http.StatusConflict, access.QueueClosed},
		{"pause", nil, http.StatusConflict, access.QueueClosed},
		{"reopen", nil, http.StatusOK, access.QueueOpen},
	}
	version := int64(1)
	for i, s := range steps {
		res := e.command(host, q.ID, s.action, s.body)
		if res.status != s.status {
			t.Fatalf("step %d %s: status %d body %s", i, s.action, res.status, res.body)
		}
		if s.status == http.StatusConflict {
			p := res.problem(t)
			if p.Code != "invalid_transition" || p.CurrentState != string(s.state) {
				t.Errorf("step %d: problem %+v", i, p)
			}
			continue
		}
		version++
		var out View
		res.json(t, &out)
		if out.Version != version || out.State != s.state || out.MyAccess.Role != access.RoleHost {
			t.Errorf("step %d: result %+v", i, out)
		}
	}

	var types []string
	for i, ev := range e.events(q.ID) {
		if ev.Version != int64(i+1) {
			t.Fatalf("event versions not consecutive: %+v", e.events(q.ID))
		}
		types = append(types, ev.Type)
	}
	if got := fmt.Sprint(types); got != "[queue_created queue_paused queue_resumed queue_paused queue_closed queue_reopened]" {
		t.Errorf("events = %s", got)
	}
}

func TestCloseCancelAll(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addTicket(q.ID, 1, "called")
	e.addTicket(q.ID, 2, "waiting")
	e.addTicket(q.ID, 3, "waiting")

	if res := e.command(host, q.ID, "close", map[string]any{"active_tickets": "nope"}); res.status != http.StatusUnprocessableEntity {
		t.Errorf("bad mode: status %d", res.status)
	}
	if res := e.command(host, q.ID, "close", map[string]any{}); res.status != http.StatusUnprocessableEntity {
		t.Errorf("missing mode: status %d", res.status)
	}
	if res := e.command(host, q.ID, "close", map[string]any{"active_tickets": "cancel_all"}); res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	if got := e.ticketStates(q.ID); got["cancelled"] != 3 || len(got) != 1 {
		t.Errorf("tickets = %v", got)
	}
	evs := e.events(q.ID)
	var payload map[string]any
	if err := json.Unmarshal(evs[len(evs)-1].Payload, &payload); err != nil || payload["cancelled"] != float64(3) || payload["active_tickets"] != "cancel_all" {
		t.Errorf("payload = %s", evs[len(evs)-1].Payload)
	}
}

func TestCloseKeepServingKeepsTickets(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addTicket(q.ID, 1, "waiting")
	if res := e.command(host, q.ID, "close", map[string]any{"active_tickets": "keep_serving"}); res.status != http.StatusOK {
		t.Fatal(res.status)
	}
	if got := e.ticketStates(q.ID); got["waiting"] != 1 {
		t.Errorf("tickets = %v", got)
	}
}

func TestPermissions(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	manager := e.user("Manager")
	staff := e.user("Staff")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, manager, "manager")
	e.addMember(q.ID, staff, "staff")
	path := fmt.Sprintf("/queues/%d", q.ID)

	for _, c := range []struct {
		name string
		call call
		perm access.Permission
	}{
		{"staff pause", call{method: http.MethodPost, path: path + "/pause", user: staff, key: key()}, access.QueueUpdate},
		{"staff patch", call{method: http.MethodPatch, path: path, user: staff, key: key(), body: map[string]any{"name": "X"}}, access.QueueUpdate},
		{"staff close", call{method: http.MethodPost, path: path + "/close", user: staff, key: key(), body: map[string]any{"active_tickets": "cancel_all"}}, access.QueueUpdate},
		{"manager delete", call{method: http.MethodDelete, path: path, user: manager, key: key()}, access.QueueDelete},
		{"staff delete", call{method: http.MethodDelete, path: path, user: staff, key: key()}, access.QueueDelete},
	} {
		res := e.do(c.call)
		if res.status != http.StatusForbidden {
			t.Errorf("%s: status %d body %s", c.name, res.status, res.body)
			continue
		}
		if p := res.problem(t); p.Code != "forbidden" || p.RequiredPermission != c.perm {
			t.Errorf("%s: problem %+v", c.name, p)
		}
	}

	res := e.command(manager, q.ID, "pause", nil)
	if res.status != http.StatusOK {
		t.Fatalf("manager pause: %d", res.status)
	}
	var out View
	res.json(t, &out)
	if out.MyAccess.Role != access.RoleManager {
		t.Errorf("manager my_access = %+v", out.MyAccess)
	}
	if got := e.events(q.ID); len(got) != 2 {
		t.Errorf("refused commands must write nothing: %d events", len(got))
	}
}

func TestUpdateQueue(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q", "description": "Old", "cap": 10})
	path := fmt.Sprintf("/queues/%d", q.ID)

	res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(),
		body:   `{"name":"New name","description":null,"cap":null,"time_zone":"Europe/Berlin"}`,
		header: map[string]string{"Content-Type": "application/merge-patch+json"}})
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var got View
	res.json(t, &got)
	if got.Name != "New name" || got.Description != nil || got.Cap != nil || got.TimeZone != "Europe/Berlin" || got.NearFrontThreshold != 3 || got.Version != 2 || got.MyAccess.Role != access.RoleHost {
		t.Errorf("updated = %+v", got)
	}
	evs := e.events(q.ID)
	if evs[len(evs)-1].Type != "queue_updated" || string(evs[len(evs)-1].Payload) != `{"fields": ["name", "description", "cap", "time_zone"]}` {
		t.Errorf("event = %s %s", evs[len(evs)-1].Type, evs[len(evs)-1].Payload)
	}

	res = e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"cap":25,"show_full_phone":true}`})
	got = View{}
	res.json(t, &got)
	if got.Cap == nil || *got.Cap != 25 || !got.ShowFullPhone || got.Name != "New name" {
		t.Errorf("second patch = %+v", got)
	}

	for body, want := range map[string]string{
		`{}`:                          "",
		`{"name":null}`:               "/name",
		`{"name":"  "}`:               "/name",
		`{"cap":0}`:                   "/cap",
		`{"near_front_threshold":21}`: "/near_front_threshold",
		`{"time_zone":"Nowhere/X"}`:   "/time_zone",
		`{"slug":"abc"}`:              "/slug",
	} {
		res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: body})
		if res.status != http.StatusUnprocessableEntity {
			t.Errorf("%s: status %d", body, res.status)
			continue
		}
		if p := res.problem(t); len(p.Errors) == 0 || p.Errors[0].Pointer != want {
			t.Errorf("%s: problem %+v", body, p)
		}
	}
	if res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"name":5}`}); res.status != http.StatusBadRequest {
		t.Errorf("wrong type: status %d", res.status)
	}
}

func TestDeleteQueue(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addTicket(q.ID, 1, "waiting")
	path := fmt.Sprintf("/queues/%d", q.ID)
	k := key()

	res := e.do(call{method: http.MethodDelete, path: path, user: host, key: k})
	if res.status != http.StatusNoContent || len(res.body) != 0 {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	if res := e.do(call{method: http.MethodDelete, path: path, user: host, key: k}); res.status != http.StatusNoContent {
		t.Errorf("replayed delete: status %d", res.status)
	}
	if res := e.do(call{method: http.MethodDelete, path: path, user: host, key: key()}); res.status != http.StatusNotFound {
		t.Errorf("second delete: status %d", res.status)
	}
	if res := e.do(call{method: http.MethodGet, path: path, user: host}); res.status != http.StatusNotFound {
		t.Errorf("get after delete: status %d", res.status)
	}
	if got := e.ticketStates(q.ID); got["cancelled"] != 1 {
		t.Errorf("tickets = %v", got)
	}
	var state string
	var deleted pgtype.Timestamptz
	if err := e.pool.QueryRow(context.Background(), `SELECT state, deleted_at FROM queue WHERE id = $1`, q.ID).Scan(&state, &deleted); err != nil || access.QueueState(state) != access.QueueClosed || !deleted.Valid {
		t.Errorf("row: state %q deleted %v err %v", state, deleted, err)
	}
	if evs := e.events(q.ID); evs[len(evs)-1].Type != "queue_deleted" {
		t.Errorf("events = %+v", evs)
	}
}

func TestReplayedCommandReturnsFirstAnswer(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	k := key()
	path := fmt.Sprintf("/queues/%d/pause", q.ID)
	first := e.do(call{method: http.MethodPost, path: path, user: host, key: k})
	second := e.do(call{method: http.MethodPost, path: path, user: host, key: k})
	if first.status != http.StatusOK || second.status != http.StatusOK {
		t.Fatalf("statuses %d %d (%s)", first.status, second.status, second.body)
	}
	var a, b View
	first.json(t, &a)
	second.json(t, &b)
	if a.Version != 2 || b.Version != 2 {
		t.Errorf("versions %d %d", a.Version, b.Version)
	}
	res := e.do(call{method: http.MethodPost, path: fmt.Sprintf("/queues/%d/resume", q.ID), user: host, key: k})
	if res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "idempotency_key_reused" {
		t.Errorf("key on another route: status %d body %s", res.status, res.body)
	}
}

func TestConcurrentCommandsKeepVersionsConsecutive(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	var wg sync.WaitGroup
	statuses := make([]int, 30)
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			action := "pause"
			if i%2 == 1 {
				action = "resume"
			}
			statuses[i] = e.command(host, q.ID, action, nil).status
		}()
	}
	wg.Wait()
	ok := 0
	for _, s := range statuses {
		switch s {
		case http.StatusOK:
			ok++
		case http.StatusConflict:
		default:
			t.Fatalf("unexpected status %d", s)
		}
	}
	evs := e.events(q.ID)
	if len(evs) != ok+1 {
		t.Fatalf("events %d, successful commands %d", len(evs), ok)
	}
	for i, ev := range evs {
		if ev.Version != int64(i+1) {
			t.Fatalf("versions not consecutive at %d: %d", i, ev.Version)
		}
		if i > 0 && ev.Type == evs[i-1].Type {
			t.Fatalf("two %s in a row at version %d", ev.Type, ev.Version)
		}
	}
	var version int64
	if err := e.pool.QueryRow(context.Background(), `SELECT version FROM queue WHERE id = $1`, q.ID).Scan(&version); err != nil || version != int64(len(evs)) {
		t.Errorf("queue version %d, events %d", version, len(evs))
	}
}

func TestBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	res := e.command(host, q.ID, "pause", nil)
	if res.status != http.StatusServiceUnavailable || res.header.Get("Retry-After") != "1" {
		t.Fatalf("status %d retry-after %q body %s", res.status, res.header.Get("Retry-After"), res.body)
	}
	if p := res.problem(t); p.Code != "queue_busy" {
		t.Errorf("problem %+v", p)
	}
	if waited := time.Since(start); waited < 1500*time.Millisecond {
		t.Errorf("answered after %v, want about 2s", waited)
	}
}

func (e *env) setLimits(hosted, tickets int32) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `UPDATE instance_limit SET queues_per_host = $1, active_tickets_per_queue = $2`, hosted, tickets); err != nil {
		e.t.Fatal(err)
	}
}

func TestChangedLimitsApplyToQueues(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	create := func(body map[string]any) result {
		return e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: body})
	}
	wantCap := func(res result) {
		t.Helper()
		if res.status != http.StatusUnprocessableEntity {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		if p := res.problem(t); len(p.Errors) != 1 || p.Errors[0].Pointer != "/cap" || p.Errors[0].Code != "out_of_range" {
			t.Fatalf("errors = %+v", p.Errors)
		}
	}

	e.setLimits(2, 600)
	q := e.createQueue(host, map[string]any{"name": "Q", "cap": 600})
	wantCap(create(map[string]any{"name": "Q", "cap": 601}))
	path := fmt.Sprintf("/queues/%d", q.ID)
	patch := func(body string) result {
		return e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: body})
	}
	wantCap(patch(`{"cap":601}`))

	e.setLimits(1, 50)
	if res := patch(`{"name":"Renamed","cap":600}`); res.status != http.StatusOK {
		t.Fatalf("keeping a cap above the new limit: %d %s", res.status, res.body)
	}
	wantCap(patch(`{"cap":599}`))
	if res := patch(`{"cap":50}`); res.status != http.StatusOK {
		t.Fatalf("cap at the limit: %d %s", res.status, res.body)
	}
	if res := create(map[string]any{"name": "Q"}); res.status != http.StatusConflict || res.problem(t).Code != "host_queue_limit" {
		t.Fatalf("second queue: %d %s", res.status, res.body)
	}
	e.setLimits(2, 50)
	e.createQueue(host, map[string]any{"name": "Q"})
}

func TestCreateQueueCounterCountRange(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	if q := e.createQueue(host, map[string]any{"name": "Q", "counter_count": 5}); q.CounterCount != 5 {
		t.Errorf("counter_count = %d, want 5", q.CounterCount)
	}

	res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: map[string]any{"name": "Q", "counter_count": 6}})
	if res.status != http.StatusUnprocessableEntity {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	if p := res.problem(t); p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Pointer != "/counter_count" || p.Errors[0].Code != "out_of_range" {
		t.Errorf("problem = %+v", p)
	}
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM queue`).Scan(&n); err != nil || n != 1 {
		t.Errorf("queues = %d (%v), want 1", n, err)
	}
}

func TestHostQueueLimitHoldsForSimultaneousCreates(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	for range 9 {
		e.createQueue(host, map[string]any{"name": "Q"})
	}
	ctx := context.Background()
	connect := func() *pgx.Conn {
		conn, err := pgx.ConnectConfig(ctx, e.pool.Config().ConnConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(ctx) })
		return conn
	}
	holder, watcher := connect(), connect()
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE queue IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make([]result, 5)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: map[string]any{"name": "Q"}})
		}()
	}
	waiting, want := 0, min(len(results), int(e.pool.Config().MaxConns))
	for deadline := time.Now().Add(1500 * time.Millisecond); waiting < want && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if err := watcher.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if waiting < want {
		t.Fatalf("%d creates were waiting at once, want %d", waiting, want)
	}
	created := 0
	for _, res := range results {
		switch {
		case res.status == http.StatusCreated:
			created++
		case res.status != http.StatusConflict || res.problem(t).Code != "host_queue_limit":
			t.Errorf("status %d body %s", res.status, res.body)
		}
	}
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM queue`).Scan(&n); err != nil || n != 10 || created != 1 {
		t.Errorf("created %d, queues = %d (%v), want 1 and 10", created, n, err)
	}
}
