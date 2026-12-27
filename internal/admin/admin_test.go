package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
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
	svc    *Service
	router http.Handler
	admin  uuid.UUID

	settings *ratelimiter.LiveSettings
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
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), auth.Principal{User: repo.AppUser{ID: id}})))
		})
	}
	settings := ratelimiter.NewLiveSettings(repo.New(pool), zap.NewNop().Sugar())
	svc := NewService(postgresql.NewStore(pool), notify.NewPlanner(false), zap.NewNop().Sugar()).WithRateLimits(settings, nil)
	r := chi.NewRouter()
	r.Route("/api/v1", NewHandler(svc, requireUser, zap.NewNop().Sugar()).Routes)
	e := &env{t: t, pool: pool, svc: svc, router: r, settings: settings}
	e.admin = e.user("root@example.test")
	if changed, err := svc.GrantAdmin(context.Background(), " ROOT@example.test "); err != nil || !changed {
		t.Fatalf("grant = %v, %v", changed, err)
	}
	return e
}

func (e *env) user(email string) uuid.UUID {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	if _, err := repo.New(e.pool).CreateUser(context.Background(), repo.CreateUserParams{ID: id, Email: email, DisplayName: "Test user"}); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) scan(query string, dst any, args ...any) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(), query, args...).Scan(dst); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) exec(query string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), query, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) queue(slug string, host uuid.UUID) int64 {
	e.t.Helper()
	var id int64
	e.scan(`INSERT INTO queue (slug, name, version) VALUES ($1, 'Q', 1) RETURNING id`, &id, slug)
	e.exec(`INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, 'host')`, id, host)
	e.exec(`
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key)
VALUES
    ($1, 1, 1, 'A', sha256(($1::bigint || 'a')::text::bytea), 'waiting', 1),
    ($1, 1, 2, 'B', sha256(($1::bigint || 'b')::text::bytea), 'waiting', 2)`, id)
	return id
}

func (e *env) do(method, path string, user uuid.UUID, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/api/v1/admin"+path, strings.NewReader(body))
	if user != uuid.Nil {
		req.Header.Set("X-Test-User", user.String())
	}
	if key != "" {
		req.Header.Set(queuecmd.IdempotencyHeader, key)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder, status int) T {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d, body %s", rec.Code, status, rec.Body)
	}
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func wantProblem(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) httpx.Problem {
	t.Helper()
	p := decode[httpx.Problem](t, rec, status)
	if p.Code != code {
		t.Fatalf("code = %q, want %q", p.Code, code)
	}
	return p
}

func (e *env) actions() []string {
	e.t.Helper()
	var out []string
	e.scan(`SELECT coalesce(array_agg(action ORDER BY id), '{}') FROM admin_action`, &out)
	return out
}

func TestEveryRouteNeedsInstanceManage(t *testing.T) {
	e := newEnv(t)
	plain := e.user("plain@example.test")
	queueID := e.queue("admintest001", plain)
	routes := []struct{ method, path string }{
		{http.MethodGet, "/users"},
		{http.MethodGet, "/users/" + e.admin.String()},
		{http.MethodGet, "/users/" + uuid.NewString()},
		{http.MethodPost, "/users/" + e.admin.String() + "/disable"},
		{http.MethodPost, "/users/" + e.admin.String() + "/enable"},
		{http.MethodPost, fmt.Sprintf("/queues/%d/close", queueID)},
		{http.MethodGet, "/limits"},
		{http.MethodPatch, "/limits"},
		{http.MethodGet, "/rate-limits"},
		{http.MethodPatch, "/rate-limits"},
	}
	for _, rt := range routes {
		t.Run(rt.method+" "+rt.path, func(t *testing.T) {
			wantProblem(t, e.do(rt.method, rt.path, uuid.Nil, uuid.NewString(), ""), http.StatusUnauthorized, "unauthenticated")
			p := wantProblem(t, e.do(rt.method, rt.path, plain, uuid.NewString(), ""), http.StatusForbidden, "forbidden")
			if p.RequiredPermission != access.InstanceManage {
				t.Fatalf("required_permission = %q", p.RequiredPermission)
			}
		})
	}
}

func TestListUsers(t *testing.T) {
	e := newEnv(t)
	ann, bob := e.user("ann@example.test"), e.user("bob_%@other.test")
	e.exec(`UPDATE app_user SET status = 'disabled' WHERE id = $1`, bob)

	ids := func(p userPage) []uuid.UUID {
		out := []uuid.UUID{}
		for _, u := range p.Items {
			out = append(out, u.ID)
		}
		return out
	}
	tests := []struct {
		query string
		want  []uuid.UUID
	}{
		{"", []uuid.UUID{bob, ann, e.admin}},
		{"?email=EXAMPLE", []uuid.UUID{ann, e.admin}},
		{"?email=%25", []uuid.UUID{bob}},
		{"?status=disabled", []uuid.UUID{bob}},
		{"?status=active&email=ann", []uuid.UUID{ann}},
		{"?email=nobody", []uuid.UUID{}},
	}
	for _, tt := range tests {
		page := decode[userPage](t, e.do(http.MethodGet, "/users"+tt.query, e.admin, "", ""), http.StatusOK)
		if got := ids(page); !slices.Equal(got, tt.want) || page.NextCursor != nil {
			t.Errorf("%q = %v, want %v (next %v)", tt.query, got, tt.want, page.NextCursor)
		}
	}

	first := decode[userPage](t, e.do(http.MethodGet, "/users?limit=2", e.admin, "", ""), http.StatusOK)
	if len(first.Items) != 2 || first.NextCursor == nil {
		t.Fatalf("first page = %+v", first)
	}
	second := decode[userPage](t, e.do(http.MethodGet, "/users?limit=2&cursor="+*first.NextCursor, e.admin, "", ""), http.StatusOK)
	if !slices.Equal(ids(second), []uuid.UUID{e.admin}) || second.NextCursor != nil {
		t.Fatalf("second page = %+v", second)
	}
	if !slices.Equal(second.Items[0].PlatformRoles, []string{"admin"}) || first.Items[0].PlatformRoles == nil {
		t.Fatalf("roles = %v, %v", second.Items[0].PlatformRoles, first.Items[0].PlatformRoles)
	}

	for query, pointer := range map[string]string{
		"limit=0": "/limit", "limit=201": "/limit", "limit=x": "/limit", "cursor=zz": "/cursor",
		"status=gone": "/status", "email=%00": "/email", "email=%ff": "/email", "email=" + strings.Repeat("a", 321): "/email",
	} {
		p := wantProblem(t, e.do(http.MethodGet, "/users?"+query, e.admin, "", ""), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != pointer {
			t.Errorf("%s errors = %+v", pointer, p.Errors)
		}
	}
}

func TestDisableAndEnable(t *testing.T) {
	e := newEnv(t)
	host := e.user("host@example.test")
	queueID := e.queue("admintest002", host)
	path := "/users/" + host.String()
	e.exec(`INSERT INTO auth_session (user_id, expires_at) VALUES ($1, now() + interval '1 day'), ($1, now() + interval '1 day'), ($2, now() + interval '1 day')`, host, e.admin)

	got := decode[userDetail](t, e.do(http.MethodPost, path+"/disable", e.admin, "", `{"reason": "  spam  "}`), http.StatusOK)
	if got.Status != "disabled" || got.Disabled == nil || got.Disabled.By == nil || *got.Disabled.By != e.admin || got.Disabled.Reason == nil || *got.Disabled.Reason != "spam" {
		t.Fatalf("disabled = %+v", got)
	}
	if len(got.HostedQueues) != 1 || got.HostedQueues[0].ID != queueID || got.HostedQueues[0].State != access.QueueOpen || got.HostedQueues[0].ActiveCount != 2 {
		t.Fatalf("hosted queues = %+v", got.HostedQueues)
	}
	var revoked, others int
	e.scan(`SELECT count(*) FROM auth_session WHERE user_id = $1 AND revoke_reason = 'account_disabled'`, &revoked, host)
	e.scan(`SELECT count(*) FROM auth_session WHERE user_id = $1 AND revoked_at IS NULL`, &others, e.admin)
	if revoked != 2 || others != 1 {
		t.Fatalf("revoked = %d, others live = %d", revoked, others)
	}

	again := decode[userDetail](t, e.do(http.MethodPost, path+"/disable", e.admin, "", `{"reason": "other"}`), http.StatusOK)
	if *again.Disabled.Reason != "spam" {
		t.Fatalf("repeat changed the reason: %q", *again.Disabled.Reason)
	}
	for range 2 {
		on := decode[userDetail](t, e.do(http.MethodPost, path+"/enable", e.admin, "", ""), http.StatusOK)
		if on.Status != "active" || on.Disabled != nil {
			t.Fatalf("enabled = %+v", on)
		}
	}
	bare := decode[userDetail](t, e.do(http.MethodPost, path+"/disable", e.admin, "", ""), http.StatusOK)
	if bare.Disabled == nil || bare.Disabled.Reason != nil {
		t.Fatalf("disabled without a reason = %+v", bare.Disabled)
	}
	read := decode[userDetail](t, e.do(http.MethodGet, path, e.admin, "", ""), http.StatusOK)
	if read.Status != "disabled" || read.Disabled == nil {
		t.Fatalf("get = %+v", read)
	}
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "user_disabled", "user_enabled", "user_disabled"}) {
		t.Fatalf("actions = %v", got)
	}
}

func TestDisableRefusals(t *testing.T) {
	e := newEnv(t)
	other := "/users/" + e.user("other@example.test").String() + "/disable"
	wantProblem(t, e.do(http.MethodPost, "/users/"+e.admin.String()+"/disable", e.admin, "", ""), http.StatusConflict, "cannot_disable_self")
	wantProblem(t, e.do(http.MethodPost, other, e.admin, "", `{`), http.StatusBadRequest, "malformed_request")
	wantProblem(t, e.do(http.MethodPost, other, e.admin, "", strings.Repeat(" ", 1<<20+1)), http.StatusBadRequest, "malformed_request")
	for _, body := range []string{`{"why": "x"}`, `{"reason": "a\u0000b"}`, `{"reason": "` + strings.Repeat("a", 501) + `"}`} {
		wantProblem(t, e.do(http.MethodPost, other, e.admin, "", body), http.StatusUnprocessableEntity, "validation_failed")
	}
	for _, id := range []string{uuid.NewString(), "nope"} {
		wantProblem(t, e.do(http.MethodGet, "/users/"+id, e.admin, "", ""), http.StatusNotFound, "not_found")
		wantProblem(t, e.do(http.MethodPost, "/users/"+id+"/disable", e.admin, "", ""), http.StatusNotFound, "not_found")
		wantProblem(t, e.do(http.MethodPost, "/users/"+id+"/enable", e.admin, "", ""), http.StatusNotFound, "not_found")
	}
	var disabled int
	e.scan(`SELECT count(*) FROM app_user WHERE status = 'disabled'`, &disabled)
	if disabled != 0 {
		t.Fatalf("%d accounts were disabled", disabled)
	}
}

func TestCloseQueue(t *testing.T) {
	e := newEnv(t)
	queueID := e.queue("admintest003", e.user("host@example.test"))
	path := fmt.Sprintf("/queues/%d/close", queueID)
	key := uuid.NewString()

	first := e.do(http.MethodPost, path, e.admin, key, "")
	got := decode[queueSummary](t, first, http.StatusOK)
	if got.ID != queueID || got.State != access.QueueClosed || got.ActiveCount != 0 || got.Version != 2 {
		t.Fatalf("closed = %+v", got)
	}
	replay := decode[queueSummary](t, e.do(http.MethodPost, path, e.admin, key, ""), http.StatusOK)
	if replay != got {
		t.Fatalf("replay = %+v, want %+v", replay, got)
	}
	var cancelled, events int
	e.scan(`SELECT count(*) FROM ticket WHERE queue_id = $1 AND state = 'cancelled'`, &cancelled, queueID)
	e.scan(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'queue_closed' AND version = 2 AND actor_user_id = $2 AND payload = '{"active_tickets": "cancel_all", "cancelled": 2, "by_admin": true}'`, &events, queueID, e.admin)
	if cancelled != 2 || events != 1 {
		t.Fatalf("cancelled = %d, events = %d", cancelled, events)
	}
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "queue_closed"}) {
		t.Fatalf("actions = %v", got)
	}

	wantProblem(t, e.do(http.MethodPost, path, e.admin, key, `{}`), http.StatusUnprocessableEntity, "idempotency_key_reused")
	wantProblem(t, e.do(http.MethodPost, path, e.admin, "", ""), http.StatusBadRequest, "idempotency_key_required")
	if p := wantProblem(t, e.do(http.MethodPost, path, e.admin, uuid.NewString(), ""), http.StatusConflict, "invalid_transition"); p.CurrentState != "closed" {
		t.Fatalf("current_state = %q", p.CurrentState)
	}
	e.exec(`UPDATE queue SET deleted_at = now() WHERE id = $1`, queueID)
	for _, p := range []string{path, "/queues/999999/close", "/queues/x/close"} {
		wantProblem(t, e.do(http.MethodPost, p, e.admin, uuid.NewString(), ""), http.StatusNotFound, "not_found")
	}
}

func TestCloseBusyQueue(t *testing.T) {
	e := newEnv(t)
	queueID := e.queue("admintest004", e.user("host@example.test"))
	tx, err := e.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(context.Background(), `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, queueID); err != nil {
		t.Fatal(err)
	}
	rec := e.do(http.MethodPost, fmt.Sprintf("/queues/%d/close", queueID), e.admin, uuid.NewString(), "")
	wantProblem(t, rec, http.StatusServiceUnavailable, "queue_busy")
	if rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q", rec.Header().Get("Retry-After"))
	}
}

func TestGrantAndRevokeAdmin(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if changed, err := e.svc.GrantAdmin(ctx, "root@example.test"); err != nil || changed {
		t.Fatalf("second grant = %v, %v", changed, err)
	}
	for _, want := range []bool{true, false} {
		if changed, err := e.svc.RevokeAdmin(ctx, "root@example.test"); err != nil || changed != want {
			t.Fatalf("revoke = %v, %v, want %v", changed, err, want)
		}
	}
	wantProblem(t, e.do(http.MethodGet, "/users", e.admin, "", ""), http.StatusForbidden, "forbidden")
	if _, err := e.svc.GrantAdmin(ctx, "nobody@example.test"); !errors.Is(err, ErrNoSuchUser) {
		t.Fatalf("unknown email = %v", err)
	}
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "admin_revoked"}) {
		t.Fatalf("actions = %v", got)
	}
}

func TestLimits(t *testing.T) {
	e := newEnv(t)
	got := decode[limits](t, e.do(http.MethodGet, "/limits", e.admin, "", ""), http.StatusOK)
	if got.QueuesPerHost != 10 || got.ActiveTicketsPerQueue != 500 || got.UpdatedBy != nil {
		t.Fatalf("defaults = %+v", got)
	}
	one := decode[limits](t, e.do(http.MethodPatch, "/limits", e.admin, "", `{"queues_per_host": 3}`), http.StatusOK)
	if one.QueuesPerHost != 3 || one.ActiveTicketsPerQueue != 500 || one.UpdatedBy == nil || *one.UpdatedBy != e.admin || !one.UpdatedAt.After(got.UpdatedAt) {
		t.Fatalf("one field = %+v", one)
	}
	same := decode[limits](t, e.do(http.MethodPatch, "/limits", e.admin, "", `{"queues_per_host": 3, "active_tickets_per_queue": 500}`), http.StatusOK)
	if !same.UpdatedAt.Equal(one.UpdatedAt) {
		t.Fatalf("no change moved updated_at: %v, %v", same.UpdatedAt, one.UpdatedAt)
	}
	decode[limits](t, e.do(http.MethodPatch, "/limits", e.admin, "", `{"queues_per_host": 4, "active_tickets_per_queue": 2147483647}`), http.StatusOK)
	read := decode[limits](t, e.do(http.MethodGet, "/limits", e.admin, "", ""), http.StatusOK)
	if read.QueuesPerHost != 4 || read.ActiveTicketsPerQueue != 2147483647 {
		t.Fatalf("both fields = %+v", read)
	}
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "limits_changed", "limits_changed"}) {
		t.Fatalf("actions = %v", got)
	}
	var matches bool
	e.scan(`SELECT details = '{"queues_per_host": {"from": 3, "to": 4}, "active_tickets_per_queue": {"from": 500, "to": 2147483647}}' AND actor_user_id = $1 FROM admin_action ORDER BY id DESC LIMIT 1`, &matches, e.admin)
	if !matches {
		t.Fatal("the change was not recorded with its old and new values")
	}
}

func TestLimitsValidation(t *testing.T) {
	e := newEnv(t)
	wantProblem(t, e.do(http.MethodPatch, "/limits", e.admin, "", ""), http.StatusBadRequest, "malformed_request")
	wantProblem(t, e.do(http.MethodPatch, "/limits", e.admin, "", `{"queues_per_host": "x"}`), http.StatusBadRequest, "malformed_request")
	tests := []struct{ body, pointer, code string }{
		{`{}`, "", "no_fields"},
		{`{"queues_per_host": 0}`, "/queues_per_host", "out_of_range"},
		{`{"queues_per_host": null}`, "/queues_per_host", "not_allowed"},
		{`{"active_tickets_per_queue": 2147483648}`, "/active_tickets_per_queue", "out_of_range"},
		{`{"active_tickets_per_queue": 5, "queues_per_host": -1}`, "/queues_per_host", "out_of_range"},
		{`{"members_per_queue": 5}`, "/members_per_queue", "unknown_field"},
	}
	for _, tt := range tests {
		p := wantProblem(t, e.do(http.MethodPatch, "/limits", e.admin, "", tt.body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != tt.pointer || p.Errors[0].Code != tt.code {
			t.Errorf("%s = %+v", tt.body, p.Errors)
		}
	}
	got := decode[limits](t, e.do(http.MethodGet, "/limits", e.admin, "", ""), http.StatusOK)
	if got.QueuesPerHost != 10 || got.ActiveTicketsPerQueue != 500 {
		t.Fatalf("a refused change was saved: %+v", got)
	}
}
