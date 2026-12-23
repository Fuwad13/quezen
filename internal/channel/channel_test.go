package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	router http.Handler
}

func newEnv(t *testing.T, webPush bool) *env {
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
	validate := httpx.NewValidator()
	logger := zap.NewNop().Sugar()
	queues := queue.NewHandler(queue.NewService(postgresql.NewStore(pool), "https://app.example.test"), requireUser, validate, logger)
	channels := NewHandler(NewService(postgresql.NewStore(pool), webPush), requireUser, validate, logger)
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		queues.Routes(r)
		channels.Routes(r)
	})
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

func (e *env) do(method, path string, user uuid.UUID, idemKey string, body any) result {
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
	if user != uuid.Nil {
		req.Header.Set("X-Test-User", user.String())
	}
	if idemKey != "" {
		req.Header.Set(queuecmd.IdempotencyHeader, idemKey)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func key() string { return uuid.NewString() }

func (e *env) createQueue(host uuid.UUID) int64 {
	e.t.Helper()
	res := e.do(http.MethodPost, "/queues", host, key(), map[string]any{"name": "Q"})
	if res.status != http.StatusCreated {
		e.t.Fatalf("create status %d body %s", res.status, res.body)
	}
	var q struct {
		ID int64 `json:"id"`
	}
	res.json(e.t, &q)
	return q.ID
}

func (e *env) list(user uuid.UUID, queueID int64) result {
	return e.do(http.MethodGet, fmt.Sprintf("/queues/%d/channels", queueID), user, "", nil)
}

func (e *env) put(user uuid.UUID, queueID int64, idemKey string, body any) result {
	return e.do(http.MethodPut, fmt.Sprintf("/queues/%d/channels/web-push", queueID), user, idemKey, body)
}

type event struct {
	version int64
	kind    string
	actor   *uuid.UUID
	payload map[string]any
}

func (e *env) events(queueID int64) []event {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT version, type, actor_user_id, payload FROM queue_event WHERE queue_id = $1 ORDER BY version`, queueID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []event
	for rows.Next() {
		var ev event
		var raw []byte
		if err := rows.Scan(&ev.version, &ev.kind, &ev.actor, &raw); err != nil {
			e.t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &ev.payload); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func (e *env) version(queueID int64) int64 {
	e.t.Helper()
	var v int64
	if err := e.pool.QueryRow(context.Background(), `SELECT version FROM queue WHERE id = $1`, queueID).Scan(&v); err != nil {
		e.t.Fatal(err)
	}
	return v
}

type setting struct {
	exists    bool
	enabled   bool
	updatedBy *uuid.UUID
}

func (e *env) setting(queueID int64) setting {
	e.t.Helper()
	var s setting
	rows, err := e.pool.Query(context.Background(), `SELECT enabled, updated_by FROM channel_setting WHERE queue_id = $1 AND channel = 'web_push'`, queueID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		s.exists = true
		if err := rows.Scan(&s.enabled, &s.updatedBy); err != nil {
			e.t.Fatal(err)
		}
	}
	return s
}

func expectProblem(t *testing.T, res result, status int, code string) httpx.Problem {
	t.Helper()
	if res.status != status {
		t.Fatalf("status %d, want %d (body %s)", res.status, status, res.body)
	}
	if ct := res.header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var p httpx.Problem
	res.json(t, &p)
	if p.Code != code {
		t.Fatalf("code %q, want %q", p.Code, code)
	}
	return p
}

type team struct {
	queueID int64
	host    uuid.UUID
	manager uuid.UUID
	staff   uuid.UUID
}

func (e *env) team() team {
	e.t.Helper()
	tm := team{host: e.user("Host"), manager: e.user("Manager"), staff: e.user("Staff")}
	tm.queueID = e.createQueue(tm.host)
	q := repo.New(e.pool)
	for id, role := range map[uuid.UUID]access.QueueRole{tm.manager: access.RoleManager, tm.staff: access.RoleStaff} {
		if err := q.AddQueueMember(context.Background(), repo.AddQueueMemberParams{QueueID: tm.queueID, UserID: id, Role: role}); err != nil {
			e.t.Fatal(err)
		}
	}
	return tm
}

func decodeList(t *testing.T, res result) []channelResponse {
	t.Helper()
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var list struct {
		Channels []channelResponse `json:"channels"`
	}
	res.json(t, &list)
	if len(list.Channels) != 2 || list.Channels[0].Channel != "web_push" || list.Channels[1].Channel != "sms" {
		t.Fatalf("channels = %+v", list.Channels)
	}
	return list.Channels
}

func expectChannel(t *testing.T, res result, want channelResponse) {
	t.Helper()
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var got channelResponse
	res.json(t, &got)
	if got != want {
		t.Fatalf("channel = %+v, want %+v", got, want)
	}
}

var (
	pushOn  = channelResponse{Channel: "web_push", Available: true, Enabled: true, Health: "ok"}
	pushOff = channelResponse{Channel: "web_push", Available: true, Enabled: false, Health: "ok"}
	smsOff  = channelResponse{Channel: "sms", Available: false, Enabled: false, Health: "ok"}
)

func TestListDefaults(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	for _, u := range []uuid.UUID{tm.host, tm.manager, tm.staff} {
		res := e.list(u, tm.queueID)
		got := decodeList(t, res)
		if got[0] != pushOn || got[1] != smsOff {
			t.Fatalf("channels = %+v", got)
		}
		if res.header.Get("Content-Type") != "application/json" {
			t.Fatalf("Content-Type = %q", res.header.Get("Content-Type"))
		}
	}
	var raw map[string][]map[string]json.RawMessage
	e.list(tm.host, tm.queueID).json(t, &raw)
	if len(raw["channels"][0]) != 4 {
		t.Fatalf("fields = %v", raw["channels"][0])
	}
}

func TestListWithoutVAPID(t *testing.T) {
	e := newEnv(t, false)
	tm := e.team()
	got := decodeList(t, e.list(tm.staff, tm.queueID))
	want := channelResponse{Channel: "web_push", Available: false, Enabled: true, Health: "ok"}
	if got[0] != want || got[1] != smsOff {
		t.Fatalf("channels = %+v", got)
	}
}

func TestListRefusals(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	stranger := e.user("Stranger")

	expectProblem(t, e.list(uuid.Nil, tm.queueID), http.StatusUnauthorized, "unauthenticated")
	expectProblem(t, e.list(stranger, tm.queueID), http.StatusNotFound, "not_found")
	expectProblem(t, e.list(tm.host, tm.queueID+1000), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodGet, "/queues/abc/channels", tm.host, "", nil), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodGet, "/queues/0/channels", tm.host, "", nil), http.StatusNotFound, "not_found")

	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", tm.queueID), tm.host, key(), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete status %d body %s", res.status, res.body)
	}
	expectProblem(t, e.list(tm.host, tm.queueID), http.StatusNotFound, "not_found")
}

func TestSetWebPush(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	v0 := e.version(tm.queueID)
	n0 := len(e.events(tm.queueID))

	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false}), pushOff)
	if v := e.version(tm.queueID); v != v0+1 {
		t.Fatalf("version %d, want %d", v, v0+1)
	}
	evs := e.events(tm.queueID)
	if len(evs) != n0+1 {
		t.Fatalf("events %d, want %d", len(evs), n0+1)
	}
	last := evs[len(evs)-1]
	if last.kind != "channel_updated" || last.version != v0+1 || last.actor == nil || *last.actor != tm.host ||
		last.payload["channel"] != "web_push" || last.payload["enabled"] != false || len(last.payload) != 2 {
		t.Fatalf("event = %+v", last)
	}
	s := e.setting(tm.queueID)
	if !s.exists || s.enabled || s.updatedBy == nil || *s.updatedBy != tm.host {
		t.Fatalf("setting = %+v", s)
	}
	if got := decodeList(t, e.list(tm.staff, tm.queueID)); got[0] != pushOff {
		t.Fatalf("list = %+v", got)
	}

	expectChannel(t, e.put(tm.manager, tm.queueID, key(), map[string]any{"enabled": true}), pushOn)
	if v := e.version(tm.queueID); v != v0+2 {
		t.Fatalf("version %d, want %d", v, v0+2)
	}
	evs = e.events(tm.queueID)
	if len(evs) != n0+2 || evs[len(evs)-1].payload["enabled"] != true || *evs[len(evs)-1].actor != tm.manager {
		t.Fatalf("events = %+v", evs)
	}
	s = e.setting(tm.queueID)
	if !s.enabled || *s.updatedBy != tm.manager {
		t.Fatalf("setting = %+v", s)
	}
}

func TestSetWebPushUnchanged(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	v0 := e.version(tm.queueID)
	n0 := len(e.events(tm.queueID))

	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": true}), pushOn)
	if e.version(tm.queueID) != v0 || len(e.events(tm.queueID)) != n0 || e.setting(tm.queueID).exists {
		t.Fatal("enabling the default wrote something")
	}

	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false}), pushOff)
	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false}), pushOff)
	if e.version(tm.queueID) != v0+1 || len(e.events(tm.queueID)) != n0+1 {
		t.Fatal("a repeated disable wrote something")
	}
}

func TestSetWebPushWithoutVAPID(t *testing.T) {
	e := newEnv(t, false)
	tm := e.team()
	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false}),
		channelResponse{Channel: "web_push", Available: false, Enabled: false, Health: "ok"})
	if s := e.setting(tm.queueID); !s.exists || s.enabled {
		t.Fatalf("setting = %+v", s)
	}
	if got := decodeList(t, e.list(tm.host, tm.queueID)); got[0].Enabled || got[0].Available {
		t.Fatalf("list = %+v", got)
	}
}

func TestSetWebPushOnClosedQueue(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	res := e.do(http.MethodPost, fmt.Sprintf("/queues/%d/close", tm.queueID), tm.host, key(), map[string]any{"active_tickets": "keep_serving"})
	if res.status != http.StatusOK {
		t.Fatalf("close status %d body %s", res.status, res.body)
	}
	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false}), pushOff)
}

func TestSetWebPushRefusals(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	stranger := e.user("Stranger")
	v0 := e.version(tm.queueID)
	off := map[string]any{"enabled": false}

	p := expectProblem(t, e.put(tm.staff, tm.queueID, key(), off), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.QueueManageChannels {
		t.Fatalf("required_permission = %q", p.RequiredPermission)
	}
	expectProblem(t, e.put(uuid.Nil, tm.queueID, key(), off), http.StatusUnauthorized, "unauthenticated")
	expectProblem(t, e.put(stranger, tm.queueID, key(), off), http.StatusNotFound, "not_found")
	expectProblem(t, e.put(tm.host, tm.queueID+1000, key(), off), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodPut, "/queues/abc/channels/web-push", tm.host, key(), off), http.StatusNotFound, "not_found")
	expectProblem(t, e.put(tm.host, tm.queueID, "", off), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, e.put(tm.host, tm.queueID, "not-a-uuid", off), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, e.put(tm.host, tm.queueID, key(), `{"enabled":`), http.StatusBadRequest, "malformed_request")
	expectProblem(t, e.put(tm.host, tm.queueID, key(), `{"enabled":"yes"}`), http.StatusBadRequest, "malformed_request")

	for _, body := range []string{`{}`, `{"enabled":null}`} {
		p := expectProblem(t, e.put(tm.host, tm.queueID, key(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != "/enabled" || p.Errors[0].Code != "required" {
			t.Fatalf("%s: errors = %+v", body, p.Errors)
		}
	}
	p = expectProblem(t, e.put(tm.host, tm.queueID, key(), `{"enabled":false,"sms":true}`), http.StatusUnprocessableEntity, "validation_failed")
	if len(p.Errors) != 1 || p.Errors[0].Pointer != "/sms" || p.Errors[0].Code != "unknown_field" {
		t.Fatalf("errors = %+v", p.Errors)
	}

	if e.version(tm.queueID) != v0 || e.setting(tm.queueID).exists {
		t.Fatal("a refused request wrote something")
	}

	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", tm.queueID), tm.host, key(), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete status %d body %s", res.status, res.body)
	}
	expectProblem(t, e.put(tm.host, tm.queueID, key(), off), http.StatusNotFound, "not_found")
}

func TestSetWebPushIdempotency(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	k := key()
	first := e.put(tm.host, tm.queueID, k, map[string]any{"enabled": false})
	expectChannel(t, first, pushOff)
	n := len(e.events(tm.queueID))

	expectChannel(t, e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": true}), pushOn)
	expectChannel(t, e.put(tm.host, tm.queueID, k, map[string]any{"enabled": false}), pushOff)
	if got := len(e.events(tm.queueID)); got != n+1 {
		t.Fatalf("events %d, want %d", got, n+1)
	}
	if !e.setting(tm.queueID).enabled {
		t.Fatal("the replay changed the setting")
	}
	expectProblem(t, e.put(tm.host, tm.queueID, k, map[string]any{"enabled": true}), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t, true)
	tm := e.team()
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, tm.queueID); err != nil {
		t.Fatal(err)
	}
	res := e.put(tm.host, tm.queueID, key(), map[string]any{"enabled": false})
	expectProblem(t, res, http.StatusServiceUnavailable, "queue_busy")
	if res.header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After %q", res.header.Get("Retry-After"))
	}
}
