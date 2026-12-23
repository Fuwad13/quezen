package invitation

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/queue"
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

type person struct {
	id    uuid.UUID
	email string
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
	members := member.NewHandler(member.NewService(postgresql.NewStore(pool)), requireUser, validate, logger)
	invitations := NewHandler(NewService(postgresql.NewStore(pool)), requireUser, validate, logger)
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		queues.Routes(r)
		members.Routes(r)
		invitations.Routes(r)
	})
	return &env{t: t, pool: pool, router: r}
}

func (e *env) user(name string) person {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	email := fmt.Sprintf("%s-%s@Example.test", name, id)
	if _, err := repo.New(e.pool).CreateUser(context.Background(), repo.CreateUserParams{ID: id, Email: email, DisplayName: name}); err != nil {
		e.t.Fatal(err)
	}
	return person{id: id, email: email}
}

func (e *env) addMember(queueID int64, userID uuid.UUID, role access.QueueRole) {
	e.t.Helper()
	if err := repo.New(e.pool).AddQueueMember(context.Background(), repo.AddQueueMemberParams{QueueID: queueID, UserID: userID, Role: role}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) fill(queueID int64, members int) {
	e.t.Helper()
	for i := 0; i < members; i++ {
		e.addMember(queueID, e.user(fmt.Sprintf("Member%d", i)).id, access.RoleStaff)
	}
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) scalar(sql string, args ...any) any {
	e.t.Helper()
	var v any
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&v); err != nil {
		e.t.Fatal(err)
	}
	return v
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
		t.Fatalf("Content-Type = %q, want application/problem+json (status %d body %s)", ct, r.status, r.body)
	}
	var p httpx.Problem
	r.json(t, &p)
	return p
}

func (e *env) do(method, path string, user uuid.UUID, key string, body any) result {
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
	if key != "" {
		req.Header.Set(queuecmdHeader, key)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

const queuecmdHeader = "Idempotency-Key"

func key() string { return uuid.NewString() }

func (e *env) queue(host uuid.UUID) int64 {
	e.t.Helper()
	res := e.do(http.MethodPost, "/queues", host, key(), map[string]any{"name": "Front desk"})
	if res.status != http.StatusCreated {
		e.t.Fatalf("create queue: %d %s", res.status, res.body)
	}
	var q struct {
		ID int64 `json:"id"`
	}
	res.json(e.t, &q)
	return q.ID
}

func (e *env) invite(host uuid.UUID, queueID int64, email, role string) result {
	return e.do(http.MethodPost, fmt.Sprintf("/queues/%d/invitations", queueID), host, key(), map[string]any{"email": email, "role": role})
}

func (e *env) invited(host uuid.UUID, queueID int64, email, role string) invitationResponse {
	e.t.Helper()
	res := e.invite(host, queueID, email, role)
	if res.status != http.StatusCreated {
		e.t.Fatalf("invite %s: %d %s", email, res.status, res.body)
	}
	var inv invitationResponse
	res.json(e.t, &inv)
	return inv
}

func (e *env) lapse(id int64) {
	e.exec(`UPDATE queue_invitation SET created_at = now() - interval '8 days', expires_at = now() - interval '1 day' WHERE id = $1`, id)
}

func (e *env) status(id int64) string {
	return e.scalar(`SELECT status FROM queue_invitation WHERE id = $1`, id).(string)
}

func (e *env) version(queueID int64) int64 {
	return e.scalar(`SELECT version FROM queue WHERE id = $1`, queueID).(int64)
}

func (e *env) eventCount(queueID int64) int64 {
	return e.scalar(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, queueID).(int64)
}

func expectProblem(t *testing.T, name string, res result, status int, code string) httpx.Problem {
	t.Helper()
	if res.status != status {
		t.Fatalf("%s: status %d, want %d (body %s)", name, res.status, status, res.body)
	}
	p := res.problem(t)
	if p.Code != code {
		t.Fatalf("%s: code %q, want %q", name, p.Code, code)
	}
	return p
}

func accept(e *env, user uuid.UUID, id int64, k string) result {
	return e.do(http.MethodPost, fmt.Sprintf("/me/invitations/%d/accept", id), user, k, nil)
}

func decline(e *env, user uuid.UUID, id int64, k string) result {
	return e.do(http.MethodPost, fmt.Sprintf("/me/invitations/%d/decline", id), user, k, nil)
}

func revoke(e *env, user uuid.UUID, queueID, id int64, k string) result {
	return e.do(http.MethodDelete, fmt.Sprintf("/queues/%d/invitations/%d", queueID, id), user, k, nil)
}

func TestCreateInvitation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	before := e.version(q)
	k := key()
	path := fmt.Sprintf("/queues/%d/invitations", q)
	body := map[string]any{"email": "Helper@Example.com", "role": "manager"}

	res := e.do(http.MethodPost, path, host.id, k, body)
	if res.status != http.StatusCreated {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var inv invitationResponse
	res.json(t, &inv)
	if inv.ID < 1 || inv.Email != "Helper@Example.com" || inv.Role != "manager" || inv.Status != "pending" {
		t.Errorf("invitation %+v", inv)
	}
	if ttl := inv.ExpiresAt.Sub(inv.CreatedAt); ttl != InvitationTTL {
		t.Errorf("expires after %v, want %v", ttl, InvitationTTL)
	}
	if loc := res.header.Get("Location"); loc != fmt.Sprintf("/api/v1/queues/%d/invitations/%d", q, inv.ID) {
		t.Errorf("Location = %q", loc)
	}
	if invitedBy := e.scalar(`SELECT invited_by FROM queue_invitation WHERE id = $1`, inv.ID); invitedBy == nil {
		t.Error("invited_by not set")
	}

	replay := e.do(http.MethodPost, path, host.id, k, body)
	var again invitationResponse
	replay.json(t, &again)
	if replay.status != http.StatusCreated || again != inv {
		t.Errorf("replay %d %s", replay.status, replay.body)
	}
	if n := e.scalar(`SELECT count(*) FROM queue_invitation WHERE queue_id = $1`, q).(int64); n != 1 {
		t.Errorf("invitations after replay = %d", n)
	}
	expectProblem(t, "reused key", e.do(http.MethodPost, path, host.id, k, map[string]any{"email": "other@example.com", "role": "staff"}), http.StatusUnprocessableEntity, "idempotency_key_reused")

	if e.version(q) != before || e.eventCount(q) != before {
		t.Errorf("create changed the queue: version %d events %d, want %d", e.version(q), e.eventCount(q), before)
	}
}

func TestCreateInvitationValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	path := fmt.Sprintf("/queues/%d/invitations", q)

	expectProblem(t, "no key", e.do(http.MethodPost, path, host.id, "", map[string]any{"email": "a@example.com", "role": "staff"}), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, "malformed", e.do(http.MethodPost, path, host.id, key(), "{"), http.StatusBadRequest, "malformed_request")
	for _, c := range []struct {
		name    string
		body    any
		pointer string
	}{
		{"bad email", map[string]any{"email": "not-an-email", "role": "staff"}, "/email"},
		{"no email", map[string]any{"role": "staff"}, "/email"},
		{"host role", map[string]any{"email": "a@example.com", "role": "host"}, "/role"},
		{"no role", map[string]any{"email": "a@example.com"}, "/role"},
		{"unknown field", map[string]any{"email": "a@example.com", "role": "staff", "note": "x"}, "/note"},
		{"too long", map[string]any{"email": strings.Repeat("a", 312) + "@example.com", "role": "staff"}, "/email"},
	} {
		p := expectProblem(t, c.name, e.do(http.MethodPost, path, host.id, key(), c.body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) == 0 || p.Errors[0].Pointer != c.pointer {
			t.Errorf("%s: errors %+v", c.name, p.Errors)
		}
	}
	if n := e.scalar(`SELECT count(*) FROM queue_invitation`).(int64); n != 0 {
		t.Errorf("invalid requests stored %d invitations", n)
	}
}

func TestCreateInvitationAccess(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	manager := e.user("Manager")
	outsider := e.user("Outsider")
	q := e.queue(host.id)
	e.addMember(q, manager.id, access.RoleManager)

	p := expectProblem(t, "manager", e.invite(manager.id, q, "a@example.com", "staff"), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.QueueManageMembers {
		t.Errorf("required_permission = %q", p.RequiredPermission)
	}
	expectProblem(t, "outsider", e.invite(outsider.id, q, "a@example.com", "staff"), http.StatusNotFound, "not_found")
	expectProblem(t, "unknown queue", e.invite(host.id, q+1000, "a@example.com", "staff"), http.StatusNotFound, "not_found")
	expectProblem(t, "bad queue id", e.do(http.MethodPost, "/queues/abc/invitations", host.id, key(), map[string]any{"email": "a@example.com", "role": "staff"}), http.StatusNotFound, "not_found")
	expectProblem(t, "signed out", e.do(http.MethodPost, fmt.Sprintf("/queues/%d/invitations", q), uuid.Nil, key(), map[string]any{"email": "a@example.com", "role": "staff"}), http.StatusUnauthorized, "unauthenticated")

	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", q), host.id, key(), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete queue: %d", res.status)
	}
	expectProblem(t, "deleted queue", e.invite(host.id, q, "a@example.com", "staff"), http.StatusNotFound, "not_found")
}

func TestCreateInvitationConflicts(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)

	expectProblem(t, "host email", e.invite(host.id, q, strings.ToUpper(host.email), "staff"), http.StatusConflict, "already_member")
	e.invited(host.id, q, "helper@example.com", "staff")
	expectProblem(t, "pending", e.invite(host.id, q, "HELPER@example.com", "manager"), http.StatusConflict, "invitation_pending")
}

func TestReinviteAfterExpiry(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	old := e.invited(host.id, q, "helper@example.com", "staff")
	e.lapse(old.ID)

	fresh := e.invited(host.id, q, "Helper@example.com", "manager")
	if fresh.ID == old.ID || fresh.Status != "pending" {
		t.Errorf("fresh %+v", fresh)
	}
	if got := e.status(old.ID); got != "expired" {
		t.Errorf("old status %q, want expired", got)
	}
	if v := e.scalar(`SELECT responded_at = expires_at FROM queue_invitation WHERE id = $1`, old.ID).(bool); !v {
		t.Error("responded_at should be the expiry time")
	}
}

func TestInvitationLimit(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	var first invitationResponse
	for i := 0; i < MaxPendingInvitations; i++ {
		inv := e.invited(host.id, q, fmt.Sprintf("p%d@example.com", i), "staff")
		if i == 0 {
			first = inv
		}
	}
	expectProblem(t, "21st", e.invite(host.id, q, "extra@example.com", "staff"), http.StatusConflict, "invitation_limit")

	e.lapse(first.ID)
	e.invited(host.id, q, "extra@example.com", "staff")
}

func TestMemberLimitOnCreate(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	e.fill(q, MaxMembers-2)
	e.invited(host.id, q, "nineteenth@example.com", "staff")
	e.fill(q, 1)
	expectProblem(t, "full", e.invite(host.id, q, "late@example.com", "staff"), http.StatusConflict, "member_limit")
}

func TestListInvitations(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	staff := e.user("Staff")
	outsider := e.user("Outsider")
	q := e.queue(host.id)
	e.addMember(q, staff.id, access.RoleStaff)
	path := fmt.Sprintf("/queues/%d/invitations", q)

	a := e.invited(host.id, q, "a@example.com", "staff")
	b := e.invited(host.id, q, "b@example.com", "manager")
	c := e.invited(host.id, q, "c@example.com", "staff")
	d := e.invited(host.id, q, "d@example.com", "staff")
	e.lapse(b.ID)
	if res := revoke(e, host.id, q, c.ID, key()); res.status != http.StatusNoContent {
		t.Fatalf("revoke: %d %s", res.status, res.body)
	}
	e.exec(`UPDATE queue_invitation SET status = 'declined', responded_at = now() WHERE id = $1`, d.ID)

	res := e.do(http.MethodGet, path, host.id, "", nil)
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var list invitationList
	res.json(t, &list)
	if len(list.Invitations) != 2 || list.Invitations[0].ID != a.ID || list.Invitations[1].ID != b.ID {
		t.Fatalf("list %+v", list.Invitations)
	}
	if list.Invitations[0].Status != "pending" || list.Invitations[1].Status != "expired" {
		t.Errorf("statuses %q %q", list.Invitations[0].Status, list.Invitations[1].Status)
	}

	empty := e.do(http.MethodGet, fmt.Sprintf("/queues/%d/invitations", e.queue(host.id)), host.id, "", nil)
	if empty.status != http.StatusOK || !strings.Contains(string(empty.body), `"invitations":[]`) {
		t.Errorf("empty list %d %s", empty.status, empty.body)
	}

	p := expectProblem(t, "staff", e.do(http.MethodGet, path, staff.id, "", nil), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.QueueManageMembers {
		t.Errorf("required_permission = %q", p.RequiredPermission)
	}
	expectProblem(t, "outsider", e.do(http.MethodGet, path, outsider.id, "", nil), http.StatusNotFound, "not_found")
	expectProblem(t, "signed out", e.do(http.MethodGet, path, uuid.Nil, "", nil), http.StatusUnauthorized, "unauthenticated")
}

func TestRevokeInvitation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	manager := e.user("Manager")
	outsider := e.user("Outsider")
	q := e.queue(host.id)
	other := e.queue(host.id)
	e.addMember(q, manager.id, access.RoleManager)
	inv := e.invited(host.id, q, "a@example.com", "staff")
	elsewhere := e.invited(host.id, other, "b@example.com", "staff")
	before := e.version(q)

	p := expectProblem(t, "manager", revoke(e, manager.id, q, inv.ID, key()), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.QueueManageMembers {
		t.Errorf("required_permission = %q", p.RequiredPermission)
	}
	expectProblem(t, "outsider", revoke(e, outsider.id, q, inv.ID, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "other queue's invitation", revoke(e, host.id, q, elsewhere.ID, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "unknown id", revoke(e, host.id, q, elsewhere.ID+1000, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "bad id", revoke(e, host.id, q, 0, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "no key", revoke(e, host.id, q, inv.ID, ""), http.StatusBadRequest, "idempotency_key_required")
	if e.status(elsewhere.ID) != "pending" {
		t.Error("revoke through another queue changed the invitation")
	}

	k := key()
	if res := revoke(e, host.id, q, inv.ID, k); res.status != http.StatusNoContent {
		t.Fatalf("revoke: %d %s", res.status, res.body)
	}
	if got := e.status(inv.ID); got != "revoked" {
		t.Errorf("status %q", got)
	}
	if res := revoke(e, host.id, q, inv.ID, k); res.status != http.StatusNoContent {
		t.Errorf("replay: %d %s", res.status, res.body)
	}
	expectProblem(t, "second revoke", revoke(e, host.id, q, inv.ID, key()), http.StatusConflict, "invitation_not_pending")
	if e.version(q) != before || e.eventCount(q) != before {
		t.Errorf("revoke changed the queue version or events")
	}

	lapsed := e.invited(host.id, q, "c@example.com", "staff")
	e.lapse(lapsed.ID)
	if res := revoke(e, host.id, q, lapsed.ID, key()); res.status != http.StatusNoContent {
		t.Errorf("revoke lapsed: %d %s", res.status, res.body)
	}
}

func TestMyInvitations(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	someone := e.user("Someone")
	q := e.queue(host.id)
	q2 := e.queue(host.id)
	q3 := e.queue(host.id)
	q4 := e.queue(host.id)
	q5 := e.queue(host.id)
	e.exec(`UPDATE queue SET name = 'Second' WHERE id = $1`, q2)

	mine := e.invited(host.id, q, strings.ToUpper(guest.email), "staff")
	second := e.invited(host.id, q2, guest.email, "manager")
	lapsed := e.invited(host.id, q3, guest.email, "staff")
	e.lapse(lapsed.ID)
	revoked := e.invited(host.id, q4, guest.email, "staff")
	if res := revoke(e, host.id, q4, revoked.ID, key()); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	e.invited(host.id, q5, guest.email, "staff")
	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", q5), host.id, key(), nil); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	e.invited(host.id, q, someone.email, "staff")
	e.exec(`UPDATE queue_invitation SET invited_by = NULL WHERE id = $1`, second.ID)

	res := e.do(http.MethodGet, "/me/invitations", guest.id, "", nil)
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var list myInvitationList
	res.json(t, &list)
	if len(list.Invitations) != 2 {
		t.Fatalf("list %+v", list.Invitations)
	}
	got, first := list.Invitations[0], list.Invitations[1]
	if got.ID != second.ID || got.QueueName != "Second" || got.Role != "manager" || got.InvitedByName != nil {
		t.Errorf("newest %+v", got)
	}
	if first.ID != mine.ID || first.QueueName != "Front desk" || first.InvitedByName == nil || *first.InvitedByName != "Host" {
		t.Errorf("oldest %+v", first)
	}
	if !first.ExpiresAt.Equal(mine.ExpiresAt) || !first.CreatedAt.Equal(mine.CreatedAt) {
		t.Errorf("times %+v vs %+v", first, mine)
	}
	if !strings.Contains(string(res.body), `"invited_by_name":null`) {
		t.Errorf("invited_by_name should be null: %s", res.body)
	}

	empty := e.do(http.MethodGet, "/me/invitations", host.id, "", nil)
	if empty.status != http.StatusOK || !strings.Contains(string(empty.body), `"invitations":[]`) {
		t.Errorf("empty %d %s", empty.status, empty.body)
	}
	expectProblem(t, "signed out", e.do(http.MethodGet, "/me/invitations", uuid.Nil, "", nil), http.StatusUnauthorized, "unauthenticated")
}

func TestAcceptInvitation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	q := e.queue(host.id)
	inv := e.invited(host.id, q, strings.ToUpper(guest.email), "manager")
	before := e.version(q)

	expectProblem(t, "host accepts someone else's", accept(e, host.id, inv.ID, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "no key", accept(e, guest.id, inv.ID, ""), http.StatusBadRequest, "idempotency_key_required")

	k := key()
	res := accept(e, guest.id, inv.ID, k)
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var out acceptedInvitation
	res.json(t, &out)
	if out.QueueID != q || out.QueueName != "Front desk" || out.Role != "manager" || out.Version != before+1 {
		t.Errorf("accepted %+v, version before %d", out, before)
	}
	if e.version(q) != before+1 || e.eventCount(q) != before+1 {
		t.Errorf("version %d events %d, want %d", e.version(q), e.eventCount(q), before+1)
	}
	var kind, actorType string
	var actor uuid.UUID
	var payload map[string]any
	if err := e.pool.QueryRow(context.Background(), `SELECT type, actor_type, actor_user_id, payload FROM queue_event WHERE queue_id = $1 AND version = $2`, q, before+1).Scan(&kind, &actorType, &actor, &payload); err != nil {
		t.Fatal(err)
	}
	if kind != "member_added" || actorType != "user" || actor != guest.id || payload["user_id"] != guest.id.String() || payload["role"] != "manager" || payload["invitation_id"] != float64(inv.ID) {
		t.Errorf("event %s %s %s %v", kind, actorType, actor, payload)
	}
	var role string
	var addedBy uuid.UUID
	if err := e.pool.QueryRow(context.Background(), `SELECT role, added_by FROM queue_member WHERE queue_id = $1 AND user_id = $2`, q, guest.id).Scan(&role, &addedBy); err != nil {
		t.Fatal(err)
	}
	if role != "manager" || addedBy != host.id {
		t.Errorf("member role %q added_by %s", role, addedBy)
	}
	if e.status(inv.ID) != "accepted" || e.scalar(`SELECT accepted_by FROM queue_invitation WHERE id = $1`, inv.ID) == nil {
		t.Error("invitation not marked accepted")
	}

	replay := accept(e, guest.id, inv.ID, k)
	var again acceptedInvitation
	replay.json(t, &again)
	if replay.status != http.StatusOK || again != out {
		t.Errorf("replay %d %s", replay.status, replay.body)
	}
	expectProblem(t, "accept twice", accept(e, guest.id, inv.ID, key()), http.StatusConflict, "invitation_not_pending")

	view := e.do(http.MethodGet, fmt.Sprintf("/queues/%d", q), guest.id, "", nil)
	if view.status != http.StatusOK || !strings.Contains(string(view.body), `"role":"manager"`) {
		t.Errorf("new member view %d %s", view.status, view.body)
	}
	members := e.do(http.MethodGet, fmt.Sprintf("/queues/%d/members", q), host.id, "", nil)
	if members.status != http.StatusOK || !strings.Contains(string(members.body), guest.id.String()) {
		t.Errorf("members list %d %s", members.status, members.body)
	}
	expectProblem(t, "unknown id", accept(e, guest.id, inv.ID+1000, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "bad id", e.do(http.MethodPost, "/me/invitations/x/accept", guest.id, key(), nil), http.StatusNotFound, "not_found")
	expectProblem(t, "signed out", accept(e, uuid.Nil, inv.ID, key()), http.StatusUnauthorized, "unauthenticated")
}

func TestAcceptRefusals(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	q := e.queue(host.id)

	declined := e.invited(host.id, q, guest.email, "staff")
	if res := decline(e, guest.id, declined.ID, key()); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	expectProblem(t, "declined", accept(e, guest.id, declined.ID, key()), http.StatusConflict, "invitation_not_pending")

	revoked := e.invited(host.id, q, guest.email, "staff")
	if res := revoke(e, host.id, q, revoked.ID, key()); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	expectProblem(t, "revoked", accept(e, guest.id, revoked.ID, key()), http.StatusConflict, "invitation_not_pending")

	lapsed := e.invited(host.id, q, guest.email, "staff")
	e.lapse(lapsed.ID)
	expectProblem(t, "lapsed", accept(e, guest.id, lapsed.ID, key()), http.StatusConflict, "invitation_not_pending")

	joined := e.invited(host.id, q, guest.email, "staff")
	e.addMember(q, guest.id, access.RoleStaff)
	expectProblem(t, "already member", accept(e, guest.id, joined.ID, key()), http.StatusConflict, "already_member")

	gone := e.queue(host.id)
	inv := e.invited(host.id, gone, guest.email, "staff")
	if res := e.do(http.MethodDelete, fmt.Sprintf("/queues/%d", gone), host.id, key(), nil); res.status != http.StatusNoContent {
		t.Fatal(res.status)
	}
	expectProblem(t, "deleted queue", accept(e, guest.id, inv.ID, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "deleted queue decline", decline(e, guest.id, inv.ID, key()), http.StatusNotFound, "not_found")
}

func TestAcceptMemberLimit(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	q := e.queue(host.id)
	inv := e.invited(host.id, q, guest.email, "staff")
	e.fill(q, MaxMembers-1)
	before := e.version(q)
	expectProblem(t, "full", accept(e, guest.id, inv.ID, key()), http.StatusConflict, "member_limit")
	if e.version(q) != before || e.status(inv.ID) != "pending" {
		t.Error("refused accept changed state")
	}
}

func TestConcurrentAcceptsKeepMemberLimit(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.queue(host.id)
	guests := []person{e.user("GuestA"), e.user("GuestB"), e.user("GuestC")}
	ids := make([]int64, len(guests))
	for i, g := range guests {
		ids[i] = e.invited(host.id, q, g.email, "staff").ID
	}
	e.fill(q, MaxMembers-2)

	statuses := make([]int, len(guests))
	var wg sync.WaitGroup
	for i, g := range guests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i] = accept(e, g.id, ids[i], key()).status
		}()
	}
	wg.Wait()
	ok, full := 0, 0
	for _, s := range statuses {
		switch s {
		case http.StatusOK:
			ok++
		case http.StatusConflict:
			full++
		default:
			t.Fatalf("unexpected status %d", s)
		}
	}
	if ok != 1 || full != 2 {
		t.Errorf("ok %d full %d", ok, full)
	}
	if n := e.scalar(`SELECT count(*) FROM queue_member WHERE queue_id = $1`, q).(int64); n != MaxMembers {
		t.Errorf("members %d", n)
	}
}

func TestDeclineInvitation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	q := e.queue(host.id)
	inv := e.invited(host.id, q, guest.email, "staff")
	before := e.version(q)

	expectProblem(t, "someone else's", decline(e, host.id, inv.ID, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "unknown", decline(e, guest.id, inv.ID+1000, key()), http.StatusNotFound, "not_found")
	expectProblem(t, "no key", decline(e, guest.id, inv.ID, ""), http.StatusBadRequest, "idempotency_key_required")
	expectProblem(t, "signed out", decline(e, uuid.Nil, inv.ID, key()), http.StatusUnauthorized, "unauthenticated")

	k := key()
	if res := decline(e, guest.id, inv.ID, k); res.status != http.StatusNoContent {
		t.Fatalf("decline %d %s", res.status, res.body)
	}
	if e.status(inv.ID) != "declined" {
		t.Errorf("status %q", e.status(inv.ID))
	}
	if res := decline(e, guest.id, inv.ID, k); res.status != http.StatusNoContent {
		t.Errorf("replay %d", res.status)
	}
	expectProblem(t, "reused key", e.do(http.MethodPost, fmt.Sprintf("/me/invitations/%d/accept", inv.ID), guest.id, k, nil), http.StatusUnprocessableEntity, "idempotency_key_reused")
	expectProblem(t, "decline twice", decline(e, guest.id, inv.ID, key()), http.StatusConflict, "invitation_not_pending")
	if e.version(q) != before || e.eventCount(q) != before {
		t.Error("decline changed the queue")
	}

	accepted := e.invited(host.id, q, guest.email, "staff")
	if res := accept(e, guest.id, accepted.ID, key()); res.status != http.StatusOK {
		t.Fatal(res.status)
	}
	expectProblem(t, "after accept", decline(e, guest.id, accepted.ID, key()), http.StatusConflict, "invitation_not_pending")

	lapsed := e.invited(host.id, e.queue(host.id), guest.email, "staff")
	e.lapse(lapsed.ID)
	expectProblem(t, "lapsed", decline(e, guest.id, lapsed.ID, key()), http.StatusConflict, "invitation_not_pending")
}

func TestBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t)
	host := e.user("Host")
	guest := e.user("Guest")
	q := e.queue(host.id)
	inv := e.invited(host.id, q, guest.email, "staff")
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q); err != nil {
		t.Fatal(err)
	}

	for name, res := range map[string]result{
		"create": e.invite(host.id, q, "x@example.com", "staff"),
		"revoke": revoke(e, host.id, q, inv.ID, key()),
		"accept": accept(e, guest.id, inv.ID, key()),
	} {
		if res.header.Get("Retry-After") != "1" {
			t.Errorf("%s: Retry-After %q", name, res.header.Get("Retry-After"))
		}
		expectProblem(t, name, res, http.StatusServiceUnavailable, "queue_busy")
	}
	if _, err := tx.Exec(ctx, `SELECT id FROM queue_invitation WHERE id = $1 FOR UPDATE`, inv.ID); err != nil {
		t.Fatal(err)
	}
	expectProblem(t, "decline", decline(e, guest.id, inv.ID, key()), http.StatusServiceUnavailable, "queue_busy")
}
