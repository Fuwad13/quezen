package member

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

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
	validate := httpx.NewValidator()
	logger := zap.NewNop().Sugar()
	queues := queue.NewHandler(queue.NewService(postgresql.NewStore(pool), "https://app.example.test"), requireUser, validate, logger)
	members := NewHandler(NewService(postgresql.NewStore(pool)), requireUser, validate, logger)
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		queues.Routes(r)
		members.Routes(r)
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

func (e *env) addMember(queueID int64, userID uuid.UUID, role access.QueueRole) {
	e.t.Helper()
	if err := repo.New(e.pool).AddQueueMember(context.Background(), repo.AddQueueMemberParams{
		QueueID: queueID, UserID: userID, Role: role,
	}); err != nil {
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
	return e.do(http.MethodGet, fmt.Sprintf("/queues/%d/members", queueID), user, "", nil)
}

func (e *env) patch(user uuid.UUID, queueID int64, target uuid.UUID, idemKey string, body any) result {
	return e.do(http.MethodPatch, fmt.Sprintf("/queues/%d/members/%s", queueID, target), user, idemKey, body)
}

func (e *env) remove(user uuid.UUID, queueID int64, target uuid.UUID, idemKey string) result {
	return e.do(http.MethodDelete, fmt.Sprintf("/queues/%d/members/%s", queueID, target), user, idemKey, nil)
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

func (e *env) role(queueID int64, userID uuid.UUID) string {
	e.t.Helper()
	var role string
	err := e.pool.QueryRow(context.Background(), `SELECT coalesce((SELECT role FROM queue_member WHERE queue_id = $1 AND user_id = $2), '')`, queueID, userID).Scan(&role)
	if err != nil {
		e.t.Fatal(err)
	}
	return role
}

func expectProblem(t *testing.T, res result, status int, code string) httpx.Problem {
	t.Helper()
	if res.status != status {
		t.Fatalf("status %d, want %d (body %s)", res.status, status, res.body)
	}
	p := res.problem(t)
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
	e.addMember(tm.queueID, tm.manager, access.RoleManager)
	e.addMember(tm.queueID, tm.staff, access.RoleStaff)
	return tm
}

func TestListMembers(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	if _, err := e.pool.Exec(context.Background(), `UPDATE app_user SET avatar_url = 'https://img.example.test/a.png' WHERE id = $1`, tm.staff); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(context.Background(), `UPDATE queue_member SET created_at = created_at - interval '1 hour' WHERE user_id = $1`, tm.staff); err != nil {
		t.Fatal(err)
	}

	res := e.list(tm.staff, tm.queueID)
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var raw map[string][]map[string]any
	res.json(t, &raw)
	if len(raw["members"]) != 3 {
		t.Fatalf("members %v", raw)
	}
	for _, f := range []string{"user_id", "display_name", "email", "avatar_url", "role", "added_at", "is_me"} {
		if _, ok := raw["members"][0][f]; !ok {
			t.Errorf("field %s missing", f)
		}
	}
	var list memberList
	res.json(t, &list)
	order := []uuid.UUID{tm.host, tm.staff, tm.manager}
	roles := []access.QueueRole{access.RoleHost, access.RoleStaff, access.RoleManager}
	for i, m := range list.Members {
		if m.UserID != order[i] || m.Role != roles[i] {
			t.Errorf("member %d = %+v, want %s %s", i, m, order[i], roles[i])
		}
		if m.IsMe != (m.UserID == tm.staff) {
			t.Errorf("member %d is_me = %v", i, m.IsMe)
		}
		if m.AddedAt.IsZero() || m.AddedAt.Location() != time.UTC || m.Email == "" || m.DisplayName == "" {
			t.Errorf("member %d = %+v", i, m)
		}
	}
	if list.Members[0].AvatarURL != nil {
		t.Errorf("host avatar %v, want null", *list.Members[0].AvatarURL)
	}
	if a := list.Members[1].AvatarURL; a == nil || *a != "https://img.example.test/a.png" {
		t.Errorf("staff avatar %v", a)
	}

	outsider := e.user("Outsider")
	expectProblem(t, e.list(outsider, tm.queueID), http.StatusNotFound, "not_found")
	expectProblem(t, e.list(tm.host, 999999), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodGet, "/queues/abc/members", tm.host, "", nil), http.StatusNotFound, "not_found")
	expectProblem(t, e.list(uuid.Nil, tm.queueID), http.StatusUnauthorized, "unauthenticated")

	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", tm.queueID), tm.host, key(), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete queue %d %s", res.status, res.body)
	}
	expectProblem(t, e.list(tm.host, tm.queueID), http.StatusNotFound, "not_found")
}

func TestChangeRole(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	before := e.version(tm.queueID)

	k := key()
	res := e.patch(tm.host, tm.queueID, tm.staff, k, map[string]any{"role": "manager"})
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var m memberResponse
	res.json(t, &m)
	if m.UserID != tm.staff || m.Role != access.RoleManager || m.IsMe {
		t.Errorf("member %+v", m)
	}
	if got := e.version(tm.queueID); got != before+1 {
		t.Errorf("version %d, want %d", got, before+1)
	}
	evs := e.events(tm.queueID)
	last := evs[len(evs)-1]
	if len(evs) != 2 || last.kind != "member_role_changed" || last.version != before+1 || last.actor == nil || *last.actor != tm.host {
		t.Fatalf("events %+v", evs)
	}
	if last.payload["user_id"] != tm.staff.String() || last.payload["from"] != "staff" || last.payload["to"] != "manager" {
		t.Errorf("payload %v", last.payload)
	}

	var q struct {
		MyAccess struct {
			Role access.QueueRole `json:"role"`
		} `json:"my_access"`
	}
	e.do(http.MethodGet, fmt.Sprintf("/queues/%d", tm.queueID), tm.staff, "", nil).json(t, &q)
	if q.MyAccess.Role != access.RoleManager {
		t.Errorf("my_access.role %s", q.MyAccess.Role)
	}

	replay := e.patch(tm.host, tm.queueID, tm.staff, k, map[string]any{"role": "manager"})
	var replayed memberResponse
	replay.json(t, &replayed)
	if replay.status != http.StatusOK || replayed != m {
		t.Errorf("replay %d %s", replay.status, replay.body)
	}
	expectProblem(t, e.patch(tm.host, tm.queueID, tm.staff, k, map[string]any{"role": "staff"}), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if n := len(e.events(tm.queueID)); n != 2 {
		t.Errorf("events after replay %d", n)
	}

	same := e.patch(tm.host, tm.queueID, tm.staff, key(), map[string]any{"role": "manager"})
	if same.status != http.StatusOK {
		t.Fatalf("same role %d %s", same.status, same.body)
	}
	same.json(t, &m)
	if m.Role != access.RoleManager {
		t.Errorf("same role member %+v", m)
	}
	if got := e.version(tm.queueID); got != before+1 {
		t.Errorf("version after same role %d", got)
	}
	if n := len(e.events(tm.queueID)); n != 2 {
		t.Errorf("events after same role %d", n)
	}

	expectProblem(t, e.patch(tm.host, tm.queueID, tm.host, key(), map[string]any{"role": "staff"}), http.StatusConflict, "host_role_locked")
	if e.role(tm.queueID, tm.host) != "host" {
		t.Error("host role changed")
	}
}

func TestChangeRoleRefusals(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	path := fmt.Sprintf("/queues/%d/members/%s", tm.queueID, tm.staff)

	fieldCode := func(body any) string {
		t.Helper()
		p := expectProblem(t, e.patch(tm.host, tm.queueID, tm.staff, key(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != "/role" {
			t.Fatalf("errors %+v", p.Errors)
		}
		return p.Errors[0].Code
	}
	for body, want := range map[string]string{
		`{"role":"host"}`:  "not_allowed",
		`{"role":"owner"}`: "not_allowed",
		`{"role":null}`:    "not_allowed",
	} {
		if got := fieldCode(body); got != want {
			t.Errorf("%s: code %s, want %s", body, got, want)
		}
	}
	empty := expectProblem(t, e.patch(tm.host, tm.queueID, tm.staff, key(), `{}`), http.StatusUnprocessableEntity, "validation_failed")
	if len(empty.Errors) != 1 || empty.Errors[0].Pointer != "" || empty.Errors[0].Code != "no_fields" {
		t.Errorf("empty patch errors %+v", empty.Errors)
	}
	p := expectProblem(t, e.patch(tm.host, tm.queueID, tm.staff, key(), `{"role":"staff","x":1}`), http.StatusUnprocessableEntity, "validation_failed")
	if len(p.Errors) != 1 || p.Errors[0].Code != "unknown_field" {
		t.Errorf("errors %+v", p.Errors)
	}
	expectProblem(t, e.patch(tm.host, tm.queueID, tm.staff, key(), `{"role":`), http.StatusBadRequest, "malformed_request")
	expectProblem(t, e.do(http.MethodPatch, path, tm.host, "", map[string]any{"role": "manager"}), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, e.do(http.MethodPatch, path, uuid.Nil, key(), map[string]any{"role": "manager"}), http.StatusUnauthorized, "unauthenticated")

	for _, caller := range []uuid.UUID{tm.manager, tm.staff} {
		p := expectProblem(t, e.patch(caller, tm.queueID, tm.staff, key(), map[string]any{"role": "manager"}), http.StatusForbidden, "forbidden")
		if p.RequiredPermission != access.QueueManageMembers {
			t.Errorf("required_permission %q", p.RequiredPermission)
		}
	}
	outsider := e.user("Outsider")
	expectProblem(t, e.patch(outsider, tm.queueID, tm.staff, key(), map[string]any{"role": "manager"}), http.StatusNotFound, "not_found")
	expectProblem(t, e.patch(tm.host, tm.queueID, outsider, key(), map[string]any{"role": "manager"}), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodPatch, fmt.Sprintf("/queues/%d/members/nope", tm.queueID), tm.host, key(), map[string]any{"role": "manager"}), http.StatusNotFound, "not_found")
	expectProblem(t, e.patch(tm.host, 999999, tm.staff, key(), map[string]any{"role": "manager"}), http.StatusNotFound, "not_found")

	if e.role(tm.queueID, tm.staff) != "staff" {
		t.Error("staff role changed by a refused request")
	}
	if n := len(e.events(tm.queueID)); n != 1 {
		t.Errorf("events %d, want only queue_created", n)
	}
}

func TestRemoveMember(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	before := e.version(tm.queueID)

	k := key()
	res := e.remove(tm.host, tm.queueID, tm.staff, k)
	if res.status != http.StatusNoContent || len(res.body) != 0 {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	if e.role(tm.queueID, tm.staff) != "" {
		t.Error("staff still a member")
	}
	if got := e.version(tm.queueID); got != before+1 {
		t.Errorf("version %d, want %d", got, before+1)
	}
	evs := e.events(tm.queueID)
	last := evs[len(evs)-1]
	if len(evs) != 2 || last.kind != "member_removed" || last.version != before+1 || *last.actor != tm.host {
		t.Fatalf("events %+v", evs)
	}
	if last.payload["user_id"] != tm.staff.String() || last.payload["left"] != false {
		t.Errorf("payload %v", last.payload)
	}

	expectProblem(t, e.list(tm.staff, tm.queueID), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodGet, fmt.Sprintf("/queues/%d", tm.queueID), tm.staff, "", nil), http.StatusNotFound, "not_found")
	expectProblem(t, e.remove(tm.staff, tm.queueID, tm.staff, key()), http.StatusNotFound, "not_found")

	if replay := e.remove(tm.host, tm.queueID, tm.staff, k); replay.status != http.StatusNoContent {
		t.Errorf("replay %d %s", replay.status, replay.body)
	}
	expectProblem(t, e.remove(tm.host, tm.queueID, tm.manager, k), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if n := len(e.events(tm.queueID)); n != 2 {
		t.Errorf("events after replay %d", n)
	}
}

func TestLeaveQueue(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	for i, who := range []uuid.UUID{tm.staff, tm.manager} {
		k := key()
		if res := e.remove(who, tm.queueID, who, k); res.status != http.StatusNoContent {
			t.Fatalf("leave %d %s", res.status, res.body)
		}
		evs := e.events(tm.queueID)
		last := evs[len(evs)-1]
		if len(evs) != i+2 || last.kind != "member_removed" || *last.actor != who || last.payload["user_id"] != who.String() || last.payload["left"] != true {
			t.Fatalf("events %+v", evs)
		}
		if replay := e.remove(who, tm.queueID, who, k); replay.status != http.StatusNoContent {
			t.Errorf("replay after leaving %d %s", replay.status, replay.body)
		}
	}
	expectProblem(t, e.remove(tm.host, tm.queueID, tm.host, key()), http.StatusConflict, "host_role_locked")
	if e.role(tm.queueID, tm.host) != "host" {
		t.Error("host left")
	}
}

func TestRemoveRefusals(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	other := e.user("Other")
	e.addMember(tm.queueID, other, access.RoleStaff)

	for _, caller := range []uuid.UUID{tm.manager, tm.staff} {
		p := expectProblem(t, e.remove(caller, tm.queueID, other, key()), http.StatusForbidden, "forbidden")
		if p.RequiredPermission != access.QueueManageMembers {
			t.Errorf("required_permission %q", p.RequiredPermission)
		}
		expectProblem(t, e.remove(caller, tm.queueID, tm.host, key()), http.StatusForbidden, "forbidden")
	}
	outsider := e.user("Outsider")
	expectProblem(t, e.remove(outsider, tm.queueID, other, key()), http.StatusNotFound, "not_found")
	expectProblem(t, e.remove(outsider, tm.queueID, outsider, key()), http.StatusNotFound, "not_found")
	expectProblem(t, e.remove(tm.host, tm.queueID, outsider, key()), http.StatusNotFound, "not_found")
	expectProblem(t, e.do(http.MethodDelete, fmt.Sprintf("/queues/%d/members/%s", tm.queueID, other), tm.host, "", nil), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, e.do(http.MethodDelete, fmt.Sprintf("/queues/%d/members/%s", tm.queueID, other), uuid.Nil, key(), nil), http.StatusUnauthorized, "unauthenticated")
	if n := len(e.events(tm.queueID)); n != 1 {
		t.Errorf("events %d after refusals", n)
	}

	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", tm.queueID), tm.host, key(), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete queue %d %s", res.status, res.body)
	}
	expectProblem(t, e.remove(tm.host, tm.queueID, other, key()), http.StatusNotFound, "not_found")
	expectProblem(t, e.remove(other, tm.queueID, other, key()), http.StatusNotFound, "not_found")
}

func TestConcurrentMemberCommands(t *testing.T) {
	e := newEnv(t)
	tm := e.team()
	var wg sync.WaitGroup
	statuses := make([]int, 20)
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch i {
			case 10:
				statuses[i] = e.remove(tm.host, tm.queueID, tm.staff, key()).status
			case 11:
				statuses[i] = e.remove(tm.manager, tm.queueID, tm.manager, key()).status
			case 12:
				statuses[i] = e.remove(tm.manager, tm.queueID, tm.manager, key()).status
			default:
				role := "manager"
				if i%2 == 1 {
					role = "staff"
				}
				statuses[i] = e.patch(tm.host, tm.queueID, tm.staff, key(), map[string]any{"role": role}).status
			}
		}()
	}
	wg.Wait()
	if statuses[10] != http.StatusNoContent {
		t.Errorf("remove status %d", statuses[10])
	}
	if a, b := statuses[11], statuses[12]; !(a == http.StatusNoContent && b == http.StatusNotFound || a == http.StatusNotFound && b == http.StatusNoContent) {
		t.Errorf("two leaves answered %d and %d", a, b)
	}
	for i, s := range statuses {
		if i < 10 || i > 12 {
			if s != http.StatusOK && s != http.StatusNotFound {
				t.Errorf("patch %d status %d", i, s)
			}
		}
	}
	evs := e.events(tm.queueID)
	removed := false
	for i, ev := range evs {
		if ev.version != int64(i+1) {
			t.Fatalf("versions not consecutive at %d: %d", i, ev.version)
		}
		if ev.kind == "member_removed" && ev.payload["user_id"] == tm.staff.String() {
			removed = true
		} else if removed && ev.kind == "member_role_changed" {
			t.Errorf("role changed after removal at version %d", ev.version)
		}
	}
	if got := e.version(tm.queueID); got != int64(len(evs)) {
		t.Errorf("queue version %d, events %d", got, len(evs))
	}
}

func TestBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t)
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
	for _, res := range []result{
		e.patch(tm.host, tm.queueID, tm.staff, key(), map[string]any{"role": "manager"}),
		e.remove(tm.host, tm.queueID, tm.staff, key()),
	} {
		expectProblem(t, res, http.StatusServiceUnavailable, "queue_busy")
		if res.header.Get("Retry-After") != "1" {
			t.Errorf("Retry-After %q", res.header.Get("Retry-After"))
		}
	}
}
