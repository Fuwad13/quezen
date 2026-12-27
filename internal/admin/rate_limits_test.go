package admin

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func (e *env) rateLimits(method, body string) rateLimits {
	e.t.Helper()
	return decode[rateLimits](e.t, e.do(method, "/rate-limits", e.admin, "", body), http.StatusOK)
}

func (e *env) patchRateLimits(body string) rateLimits {
	e.t.Helper()
	return e.rateLimits(http.MethodPatch, body)
}

func (e *env) rateLimitRows() int {
	e.t.Helper()
	var n int
	e.scan(`SELECT count(*) FROM rate_limit`, &n)
	return n
}

func item(t *testing.T, out rateLimits, name, scope string) rateLimit {
	t.Helper()
	for _, it := range out.Items {
		if it.Name == name && it.Scope == scope {
			return it
		}
	}
	t.Fatalf("no item %s:%s in %+v", name, scope, out.Items)
	return rateLimit{}
}

func keys(out rateLimits) []string {
	got := []string{}
	for _, it := range out.Items {
		got = append(got, it.Name+":"+it.Scope)
	}
	return got
}

var listedRateLimits = []string{"requests:ip", "requests:user", "join_queue:ip", "join_queue:user", "join_total:ip", "join_total:user", "sign_up:ip", "streams:ip", "streams:user"}

func TestRateLimitsDefaults(t *testing.T) {
	e := newEnv(t)
	got := e.rateLimits(http.MethodGet, "")
	if got.Enabled || got.Store != "memory" {
		t.Fatalf("enabled = %v, store = %q without a limiter", got.Enabled, got.Store)
	}
	if !slices.Equal(keys(got), listedRateLimits) {
		t.Fatalf("items = %v, want %v", keys(got), listedRateLimits)
	}
	defaults := ratelimiter.Defaults()
	if len(got.Items) != len(defaults) {
		t.Fatalf("%d items for %d defaults", len(got.Items), len(defaults))
	}
	for id, rule := range defaults {
		it := item(t, got, string(id.Name), string(id.Scope))
		if it.Limit != rule.Limit || it.DefaultLimit != rule.Limit || it.Mode != string(rule.Mode) || it.DefaultMode != string(rule.Mode) {
			t.Errorf("%v = %+v, want %+v", id, it, rule)
		}
		if rule.Window == 0 && it.WindowSeconds != nil || rule.Window > 0 && (it.WindowSeconds == nil || *it.WindowSeconds != int(rule.Window/time.Second)) {
			t.Errorf("%v window = %v, want %v", id, it.WindowSeconds, rule.Window)
		}
		if it.UpdatedAt != nil || it.UpdatedBy != nil {
			t.Errorf("%v = %+v", id, it)
		}
	}
	raw := e.do(http.MethodGet, "/rate-limits", e.admin, "", "").Body.String()
	for _, want := range []string{`"window_seconds":null`, `"updated_at":null`, `"updated_by":null`} {
		if !strings.Contains(raw, want) {
			t.Fatalf("body has no %s: %s", want, raw)
		}
	}
}

func TestRateLimitsSayWhereTheyAreCounted(t *testing.T) {
	e := newEnv(t)
	for _, tt := range []struct {
		primary ratelimiter.Store
		store   string
	}{{nil, "memory"}, {ratelimiter.NewMemoryStore(), "redis"}} {
		e.svc.WithRateLimits(e.settings, ratelimiter.New(e.settings, tt.primary, zap.NewNop().Sugar()))
		for _, got := range []rateLimits{e.rateLimits(http.MethodGet, ""), e.patchRateLimits(`{"limits": [{"name": "requests", "scope": "ip", "mode": "enforce"}]}`)} {
			if !got.Enabled || got.Store != tt.store {
				t.Errorf("enabled = %v, store = %q, want true, %q", got.Enabled, got.Store, tt.store)
			}
		}
	}
}

func TestUpdateRateLimits(t *testing.T) {
	e := newEnv(t)
	got := e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50}, {"name": "join_total", "scope": "user", "mode": "report"}]}`)
	if !slices.Equal(keys(got), listedRateLimits) {
		t.Fatalf("items = %v", keys(got))
	}
	raised, reported := item(t, got, "join_queue", "ip"), item(t, got, "join_total", "user")
	if raised.Limit != 50 || raised.DefaultLimit != 20 || raised.Mode != "enforce" || raised.UpdatedAt == nil || raised.UpdatedBy == nil || *raised.UpdatedBy != e.admin {
		t.Fatalf("raised = %+v", raised)
	}
	if reported.Mode != "report" || reported.DefaultMode != "enforce" || reported.Limit != 30 || reported.UpdatedBy == nil {
		t.Fatalf("reported = %+v", reported)
	}
	for _, key := range []string{"requests:ip", "requests:user", "join_queue:user", "join_total:ip"} {
		name, scope, _ := strings.Cut(key, ":")
		if it := item(t, got, name, scope); it.Limit != it.DefaultLimit || it.Mode != it.DefaultMode || it.UpdatedAt != nil {
			t.Errorf("%s changed: %+v", key, it)
		}
	}
	current := e.settings.Current()
	if current[ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP}].Limit != 50 || current[ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.User}].Mode != ratelimiter.Report {
		t.Fatalf("settings were not read again: %v", current)
	}
	var nulls bool
	e.scan(`SELECT bool_and((max_count IS NULL) <> (mode IS NULL)) FROM rate_limit`, &nulls)
	if !nulls {
		t.Fatal("a value at its default was not stored as null")
	}

	both := item(t, e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "mode": "off"}]}`), "join_queue", "ip")
	if both.Limit != 50 || both.Mode != "off" {
		t.Fatalf("changing the mode lost the limit: %+v", both)
	}
	read := item(t, e.rateLimits(http.MethodGet, ""), "join_queue", "ip")
	if read.Limit != 50 || read.Mode != "off" || read.UpdatedAt == nil || !read.UpdatedAt.Equal(*both.UpdatedAt) {
		t.Fatalf("get = %+v", read)
	}
}

func TestUpdateSignUpLimit(t *testing.T) {
	e := newEnv(t)

	got := item(t, e.patchRateLimits(`{"limits": [{"name": "sign_up", "scope": "ip", "limit": 9, "mode": "enforce"}]}`), "sign_up", "ip")

	if got.Limit != 9 || got.DefaultLimit != 5 || got.Mode != "enforce" || got.DefaultMode != "report" || got.WindowSeconds == nil || *got.WindowSeconds != 3600 {
		t.Errorf("sign-ups per ip = %+v", got)
	}
	want := ratelimiter.Rule{Limit: 9, Window: time.Hour, Mode: ratelimiter.Enforce}
	if rule := e.settings.Current()[ratelimiter.ID{Name: ratelimiter.SignUp, Scope: ratelimiter.IP}]; rule != want {
		t.Errorf("settings hold %+v, want %+v", rule, want)
	}
}

func TestUpdateStreamLimits(t *testing.T) {
	e := newEnv(t)

	got := e.patchRateLimits(`{"limits": [{"name": "streams", "scope": "ip", "limit": 7}, {"name": "streams", "scope": "user", "mode": "enforce"}]}`)

	perIP, perUser := item(t, got, "streams", "ip"), item(t, got, "streams", "user")
	if perIP.Limit != 7 || perIP.DefaultLimit != 300 || perIP.Mode != "report" || perIP.WindowSeconds != nil {
		t.Errorf("streams per ip = %+v", perIP)
	}
	if perUser.Limit != 20 || perUser.Mode != "enforce" || perUser.DefaultMode != "report" || perUser.WindowSeconds != nil {
		t.Errorf("streams per user = %+v", perUser)
	}
	current := e.settings.Current()
	if current[ratelimiter.ID{Name: ratelimiter.Streams, Scope: ratelimiter.IP}].Limit != 7 || current[ratelimiter.ID{Name: ratelimiter.Streams, Scope: ratelimiter.User}].Mode != ratelimiter.Enforce {
		t.Errorf("settings were not read again: %v", current)
	}
}

func TestRateLimitNullRestoresTheDefault(t *testing.T) {
	e := newEnv(t)
	e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50, "mode": "report"}]}`)
	got := item(t, e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": null}]}`), "join_queue", "ip")
	if got.Limit != 20 || got.Mode != "report" || got.UpdatedAt == nil || e.rateLimitRows() != 1 {
		t.Fatalf("null limit = %+v, %d rows", got, e.rateLimitRows())
	}
	got = item(t, e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "mode": null}]}`), "join_queue", "ip")
	if got.Mode != "enforce" || got.UpdatedAt != nil || got.UpdatedBy != nil || e.rateLimitRows() != 0 {
		t.Fatalf("null mode = %+v, %d rows", got, e.rateLimitRows())
	}

	e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50, "mode": "off"}]}`)
	got = item(t, e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 20, "mode": "enforce"}]}`), "join_queue", "ip")
	if got.Limit != 20 || got.Mode != "enforce" || got.UpdatedAt != nil || e.rateLimitRows() != 0 {
		t.Fatalf("defaults sent as values = %+v, %d rows", got, e.rateLimitRows())
	}
	if current := e.settings.Current(); !maps.Equal(current, ratelimiter.Defaults()) {
		t.Fatalf("settings = %v", current)
	}
}

func TestUpdateRateLimitsDropsRowsThatNowMatchTheDefault(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO rate_limit (name, scope, max_count, updated_by) VALUES ('join_queue', 'ip', 20, $1)`, e.admin)
	if read := item(t, e.rateLimits(http.MethodGet, ""), "join_queue", "ip"); read.UpdatedAt != nil || read.UpdatedBy != nil {
		t.Fatalf("leftover row = %+v", read)
	}
	got := item(t, e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 20}]}`), "join_queue", "ip")
	if got.UpdatedAt != nil || got.UpdatedBy != nil || e.rateLimitRows() != 0 {
		t.Fatalf("stale row = %+v, %d rows", got, e.rateLimitRows())
	}
	if actions := e.actions(); !slices.Equal(actions, []string{"admin_granted"}) {
		t.Fatalf("actions = %v", actions)
	}

	e.exec(`INSERT INTO rate_limit (name, scope, max_count) VALUES ('join_queue', 'ip', 20)`)
	mixed := e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "mode": null}, {"name": "requests", "scope": "ip", "limit": 7}]}`)
	if it := item(t, mixed, "join_queue", "ip"); it.UpdatedAt != nil || e.rateLimitRows() != 1 {
		t.Fatalf("stale row beside a change = %+v, %d rows", it, e.rateLimitRows())
	}
	e.lastRateLimitChange(`{"requests:ip": {"limit": {"from": 300, "to": 7}}}`)
}

func (e *env) lastRateLimitChange(want string) {
	e.t.Helper()
	var details string
	e.scan(`SELECT details::text FROM admin_action WHERE action = 'rate_limits_changed' ORDER BY id DESC LIMIT 1`, &details)
	var same bool
	e.scan(`SELECT $1::jsonb = $2::jsonb`, &same, details, want)
	if !same {
		e.t.Fatalf("details = %s, want %s", details, want)
	}
}

func TestUpdateRateLimitsIsLogged(t *testing.T) {
	e := newEnv(t)
	other := e.user("second@example.test")
	if _, err := e.svc.GrantAdmin(context.Background(), "second@example.test"); err != nil {
		t.Fatal(err)
	}
	e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50}]}`)
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "admin_granted", "rate_limits_changed"}) {
		t.Fatalf("actions = %v", got)
	}
	e.lastRateLimitChange(`{"join_queue:ip": {"limit": {"from": 20, "to": 50}}}`)
	var byAdmin bool
	e.scan(`SELECT actor_user_id = $1 FROM admin_action ORDER BY id DESC LIMIT 1`, &byAdmin, e.admin)
	if !byAdmin {
		t.Fatal("the change was not recorded as the admin's")
	}

	before := item(t, e.rateLimits(http.MethodGet, ""), "join_queue", "ip")
	same := decode[rateLimits](t, e.do(http.MethodPatch, "/rate-limits", other, "", `{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50, "mode": "enforce"}, {"name": "requests", "scope": "ip", "limit": null}]}`), http.StatusOK)
	after := item(t, same, "join_queue", "ip")
	if !after.UpdatedAt.Equal(*before.UpdatedAt) || *after.UpdatedBy != e.admin || e.rateLimitRows() != 1 {
		t.Fatalf("no change wrote the row: %+v, was %+v", after, before)
	}
	if got := e.actions(); len(got) != 3 {
		t.Fatalf("no change was logged: %v", got)
	}

	mixed := e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 50}, {"name": "requests", "scope": "ip", "mode": "report"}]}`)
	e.lastRateLimitChange(`{"requests:ip": {"mode": {"from": "enforce", "to": "report"}}}`)
	if kept := item(t, mixed, "join_queue", "ip"); !kept.UpdatedAt.Equal(*before.UpdatedAt) {
		t.Fatalf("an unchanged item was written: %+v", kept)
	}
	e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": null}]}`)
	e.lastRateLimitChange(`{"join_queue:ip": {"limit": {"from": 50, "to": 20}}}`)
}

func TestRateLimitsValidation(t *testing.T) {
	e := newEnv(t)
	valid := `{"name": "requests", "scope": "ip", "limit": 7}`
	tests := []struct{ body, pointer, code string }{
		{`{}`, "/limits", "required"},
		{`{"limits": []}`, "/limits", "required"},
		{`{"limits": null}`, "/limits", "required"},
		{`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 0}]}`, "/limits/0/limit", "out_of_range"},
		{`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 1000001}]}`, "/limits/0/limit", "out_of_range"},
		{`{"limits": [{"name": "join_queue", "scope": "ip", "mode": "loud"}]}`, "/limits/0/mode", "not_allowed"},
		{`{"limits": [{"name": "join_queue", "scope": "ip", "mode": ""}]}`, "/limits/0/mode", "not_allowed"},
		{`{"limits": [{"name": "requests", "scope": "device", "limit": 5}]}`, "/limits/0/name", "not_allowed"},
		{`{"limits": [{"name": "sign_up", "scope": "user", "limit": 5}]}`, "/limits/0/name", "not_allowed"},
		{`{"limits": [{"name": "requests_protected", "scope": "ip", "limit": 5}]}`, "/limits/0/name", "not_allowed"},
		{`{"limits": [{"limit": 1}]}`, "/limits/0/name", "not_allowed"},
		{`{"limits": [` + valid + `, ` + valid + `]}`, "/limits/1/name", "not_allowed"},
		{`{"limits": [{"name": "join_queue", "scope": "ip"}]}`, "/limits/0", "no_fields"},
		{`{"limits": [` + valid + `, {"name": "join_queue", "scope": "ip", "limit": 0}]}`, "/limits/1/limit", "out_of_range"},
	}
	for _, tt := range tests {
		p := wantProblem(t, e.do(http.MethodPatch, "/rate-limits", e.admin, "", tt.body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != tt.pointer || p.Errors[0].Code != tt.code {
			t.Errorf("%s = %+v", tt.body, p.Errors)
		}
	}
	p := wantProblem(t, e.do(http.MethodPatch, "/rate-limits", e.admin, "", `{"limits": [{"name": "requests", "scope": "ip", "window_seconds": 5}]}`), http.StatusUnprocessableEntity, "validation_failed")
	if len(p.Errors) != 1 || p.Errors[0].Pointer != "/window_seconds" || p.Errors[0].Code != "unknown_field" {
		t.Errorf("unknown field = %+v", p.Errors)
	}
	for _, body := range []string{"", `{`, `{"limits": {}}`, `{"limits": [{"name": "requests", "scope": "ip", "limit": "7"}]}`, `{"limits": [{"name": "requests", "scope": "ip", "limit": 1.5}]}`, `{"limits": [{"name": "requests", "scope": "ip", "limit": 9223372036854775808}]}`} {
		wantProblem(t, e.do(http.MethodPatch, "/rate-limits", e.admin, "", body), http.StatusBadRequest, "malformed_request")
	}
	if n := e.rateLimitRows(); n != 0 {
		t.Fatalf("a refused request saved %d rows", n)
	}
	if got := e.actions(); len(got) != 1 {
		t.Fatalf("a refused request was logged: %v", got)
	}
	for _, limit := range []int{1, 1000000} {
		body, _ := json.Marshal(map[string]any{"limits": []any{map[string]any{"name": "requests", "scope": "ip", "limit": limit}}})
		if got := item(t, e.patchRateLimits(string(body)), "requests", "ip"); got.Limit != limit {
			t.Fatalf("limit = %d, want %d", got.Limit, limit)
		}
	}
}

func TestResetRateLimits(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.patchRateLimits(`{"limits": [{"name": "join_queue", "scope": "ip", "limit": 20}, {"name": "requests", "scope": "ip", "mode": "off"}]}`)
	e.exec(`INSERT INTO rate_limit (name, scope, max_count) VALUES ('sign_up', 'user', 3)`)
	command := NewService(e.svc.store, e.svc.planner, zap.NewNop().Sugar())
	if changed, err := command.ResetRateLimits(ctx); err != nil || !changed {
		t.Fatalf("reset = %v, %v", changed, err)
	}
	if n := e.rateLimitRows(); n != 0 {
		t.Fatalf("%d rows left", n)
	}
	e.lastRateLimitChange(`{"reset": true}`)
	var noActor bool
	e.scan(`SELECT actor_user_id IS NULL FROM admin_action ORDER BY id DESC LIMIT 1`, &noActor)
	if !noActor {
		t.Fatal("the reset has an actor")
	}
	if changed, err := command.ResetRateLimits(ctx); err != nil || changed {
		t.Fatalf("second reset = %v, %v", changed, err)
	}
	if got := e.actions(); !slices.Equal(got, []string{"admin_granted", "rate_limits_changed", "rate_limits_changed"}) {
		t.Fatalf("actions = %v", got)
	}
}

func TestUpdateRateLimitsLeavesUnknownRows(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO rate_limit (name, scope, max_count) VALUES ('sign_up', 'user', 3)`)
	got := e.patchRateLimits(`{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`)
	if !slices.Equal(keys(got), listedRateLimits) {
		t.Fatalf("items = %v", keys(got))
	}
	var kept bool
	e.scan(`SELECT max_count = 3 AND updated_by IS NULL FROM rate_limit WHERE name = 'sign_up' AND scope = 'user'`, &kept)
	if !kept {
		t.Fatal("the unknown row changed")
	}
}

type cancellingReader struct {
	cancel context.CancelFunc
	err    *error
}

func (r cancellingReader) ListRateLimits(ctx context.Context) ([]repo.RateLimit, error) {
	r.cancel()
	*r.err = ctx.Err()
	return nil, nil
}

func TestRefreshOutlivesTheRequest(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var refreshErr error
	e.svc.WithRateLimits(ratelimiter.NewLiveSettings(cancellingReader{cancel, &refreshErr}, zap.NewNop().Sugar()), nil)
	req := updateRateLimitsRequest{Limits: []rateLimitChange{{Name: "requests", Scope: "ip", Limit: queue.Field[int64]{Set: true, Value: 7}}}}
	if _, err := e.svc.UpdateRateLimits(ctx, e.admin, req); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil || refreshErr != nil {
		t.Fatalf("request = %v, refresh = %v", ctx.Err(), refreshErr)
	}
}

type brokenReader struct{}

func (brokenReader) ListRateLimits(context.Context) ([]repo.RateLimit, error) {
	return nil, errors.New("read failed")
}

func TestUpdateRateLimitsAnswersWhenTheRefreshFails(t *testing.T) {
	e := newEnv(t)
	e.svc.WithRateLimits(ratelimiter.NewLiveSettings(brokenReader{}, zap.NewNop().Sugar()), nil)
	got := e.patchRateLimits(`{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`)
	if item(t, got, "requests", "ip").Limit != 7 || e.rateLimitRows() != 1 {
		t.Fatalf("saved = %+v", got)
	}
}

func TestRateLimitChangesWaitForEachOther(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM instance_limit FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	timed, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(timed, http.MethodPatch, "/api/v1/admin/rate-limits", strings.NewReader(`{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`))
	req.Header.Set("X-Test-User", e.admin.String())
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	wantProblem(t, rec, http.StatusServiceUnavailable, "timeout")

	e.exec(`INSERT INTO rate_limit (name, scope, max_count) VALUES ('requests', 'ip', 9)`)
	timedReset, cancelReset := context.WithTimeout(ctx, time.Second)
	defer cancelReset()
	if changed, err := e.svc.ResetRateLimits(timedReset); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reset did not wait: %v, %v", changed, err)
	}
	var kept bool
	e.scan(`SELECT max_count = 9 FROM rate_limit`, &kept)
	if !kept {
		t.Fatal("a change went ahead while another held the lock")
	}
}

func TestRateLimitChangeKeepsWhatItWaitedFor(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO rate_limit (name, scope, max_count) VALUES ('requests', 'ip', 9)`)
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM instance_limit FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		answered <- e.do(http.MethodPatch, "/rate-limits", e.admin, "", `{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`)
	}()
	for waited := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		var waiting bool
		e.scan(`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')`, &waiting)
		if waiting {
			break
		}
		if time.Since(waited) > 5*time.Second {
			t.Fatal("the change never waited for the lock")
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE rate_limit SET mode = 'report' WHERE name = 'requests'`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := item(t, decode[rateLimits](t, <-answered, http.StatusOK), "requests", "ip")
	if got.Limit != 7 || got.Mode != "report" {
		t.Fatalf("a change was lost: %+v", got)
	}
}

func TestRateLimitsDatabaseFailure(t *testing.T) {
	e := newEnv(t)
	e.exec(`ALTER TABLE rate_limit RENAME TO rate_limit_gone`)
	wantProblem(t, e.do(http.MethodGet, "/rate-limits", e.admin, "", ""), http.StatusInternalServerError, "internal_error")
	wantProblem(t, e.do(http.MethodPatch, "/rate-limits", e.admin, uuid.NewString(), `{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`), http.StatusInternalServerError, "internal_error")
}

func TestAnAdminCanLimitSignedInRequests(t *testing.T) {
	e := newEnv(t)
	limiter := ratelimiter.New(e.settings, nil, zap.NewNop().Sugar())
	user := func(r *http.Request) (uuid.UUID, bool) {
		id, err := uuid.Parse(r.Header.Get("X-Test-User"))
		return id, err == nil
	}
	limited := httpx.RateLimit(limiter, user, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	send := func(who string) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Test-User", who)
		rec := httptest.NewRecorder()
		limited.ServeHTTP(rec, req)
		return rec.Code
	}

	got := item(t, e.patchRateLimits(`{"limits": [{"name": "requests", "scope": "user", "limit": 1}]}`), "requests", "user")
	if got.Limit != 1 || got.DefaultLimit != 300 || got.UpdatedBy == nil {
		t.Fatalf("saved = %+v", got)
	}
	signedIn := e.admin.String()
	if first, second := send(signedIn), send(signedIn); first != http.StatusOK || second != http.StatusTooManyRequests {
		t.Fatalf("signed-in requests = %d, %d, want 200, 429", first, second)
	}
	for range 2 {
		if status := send(""); status != http.StatusOK {
			t.Fatalf("guest = %d, want 200", status)
		}
	}
}

func TestRateLimitRoutesKeepTheProtectedLimit(t *testing.T) {
	e := newEnv(t)
	limiter := ratelimiter.New(e.settings, nil, zap.NewNop().Sugar())
	limited := httpx.RateLimit(limiter, nil, func(*http.Request) bool { return true })(e.router)
	send := func(method, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/api/v1/admin/rate-limits", strings.NewReader(body))
		req.Header.Set("X-Test-User", e.admin.String())
		rec := httptest.NewRecorder()
		limited.ServeHTTP(rec, req)
		return rec
	}
	e.patchRateLimits(`{"limits": [{"name": "requests", "scope": "ip", "limit": 1}]}`)
	for range 3 {
		decode[rateLimits](t, send(http.MethodGet, ""), http.StatusOK)
	}
	check := ratelimiter.Check{
		ID:    ratelimiter.ID{Name: ratelimiter.RequestsProtected, Scope: ratelimiter.IP},
		Key:   httpx.ClientKey(httptest.NewRequest(http.MethodGet, "/", nil)),
		Fixed: &ratelimiter.ProtectedRule,
	}
	for _, request := range []struct{ method, body string }{
		{http.MethodGet, ""},
		{http.MethodPatch, `{"limits": [{"name": "requests", "scope": "ip", "limit": 7}]}`},
	} {
		drained := false
		for range 2 * ratelimiter.ProtectedRule.Limit {
			if drained = !limiter.Allow(context.Background(), check).Allowed; drained {
				break
			}
		}
		if !drained {
			t.Fatal("the protected limit never refused, is Check.Fixed still honoured?")
		}
		rec := send(request.method, request.body)
		wantProblem(t, rec, http.StatusTooManyRequests, "rate_limited")
		if seconds, err := strconv.Atoi(rec.Header().Get("Retry-After")); err != nil || seconds < 1 {
			t.Fatalf("Retry-After = %q", rec.Header().Get("Retry-After"))
		}
	}
	if got := item(t, e.rateLimits(http.MethodGet, ""), "requests", "ip"); got.Limit != 1 {
		t.Fatalf("a refused request saved %+v", got)
	}
}
