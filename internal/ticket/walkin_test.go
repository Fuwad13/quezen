package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func (e *memberEnv) walkIn(user uuid.UUID, queueID int64, key string, body any) result {
	e.t.Helper()
	return e.walkInOn(e.router, user, queueID, key, body)
}

func (e *memberEnv) walkInOn(router http.Handler, user uuid.UUID, queueID int64, key string, body any) result {
	e.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case string:
		raw = []byte(b)
	default:
		var err error
		if raw, err = json.Marshal(b); err != nil {
			e.t.Fatal(err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/queues/%d/tickets", queueID), bytes.NewReader(raw))
	if user != uuid.Nil {
		req.Header.Set(testUserHeader, user.String())
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *memberEnv) added(user uuid.UUID, name string) walkInResponse {
	e.t.Helper()
	res := e.walkIn(user, e.q.ID, uuid.NewString(), map[string]any{"display_name": name})
	if res.status != http.StatusCreated {
		e.t.Fatalf("walk-in status = %d, body %s", res.status, res.body)
	}
	var out walkInResponse
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) tokenOf(statusURL string) string {
	e.t.Helper()
	u, err := url.Parse(statusURL)
	if err != nil || !strings.HasPrefix(u.Path, "/t/") {
		e.t.Fatalf("status_url = %q", statusURL)
	}
	return strings.TrimPrefix(u.Path, "/t/")
}

func TestWalkInAddsATicketLastInLine(t *testing.T) {
	e := newMemberEnv(t)
	e.waiting(2)
	var versionBefore int64
	if err := e.pool.QueryRow(context.Background(), `SELECT version FROM queue WHERE id = $1`, e.q.ID).Scan(&versionBefore); err != nil {
		t.Fatal(err)
	}
	maxKey := e.count(`SELECT max(order_key) FROM ticket WHERE queue_id = $1`, e.q.ID)

	got := e.added(e.staff, "  Karim  ")
	tk := got.Ticket
	if tk.DisplayName != "Karim" || tk.State != stateWaiting || num(tk.Position) != 3 || num(tk.PeopleAhead) != 2 || tk.Number != 3 || !tk.AddedByMember || tk.Phone != nil {
		t.Fatalf("ticket = %+v", tk)
	}
	if got.Version != versionBefore+1 {
		t.Fatalf("version = %d, want %d", got.Version, versionBefore+1)
	}
	if want := testAppURL + "/t/"; !strings.HasPrefix(got.StatusURL, want) {
		t.Fatalf("status_url = %q", got.StatusURL)
	}
	if n := e.count(`SELECT order_key FROM ticket WHERE id = $1`, tk.ID); n != maxKey+orderKeyStep {
		t.Fatalf("order_key = %d, want %d", n, maxKey+orderKeyStep)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE id = $1 AND added_by = $2 AND user_id IS NULL`, tk.ID, e.staff); n != 1 {
		t.Fatal("added_by not set to the member or user_id set")
	}
	var version int64
	var payload []byte
	var actorType string
	var actorID *uuid.UUID
	if err := e.pool.QueryRow(context.Background(), `
SELECT version, payload, actor_type, actor_user_id FROM queue_event
WHERE queue_id = $1 AND type = 'ticket_joined' AND ticket_id = $2`, e.q.ID, tk.ID).Scan(&version, &payload, &actorType, &actorID); err != nil {
		t.Fatal(err)
	}
	var p map[string]any
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatal(err)
	}
	if version != got.Version || actorType != "user" || actorID == nil || *actorID != e.staff || p["added_by_member"] != true || p["number"] != float64(3) {
		t.Fatalf("event version %d actor %s %v payload %v", version, actorType, actorID, p)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND version = $2`, e.q.ID, got.Version); n != 1 {
		t.Fatalf("events at version = %d", n)
	}

	res := e.as(uuid.Nil, http.MethodGet, "/tickets/"+e.tokenOf(got.StatusURL), "")
	if res.status != http.StatusOK {
		t.Fatalf("status page = %d, body %s", res.status, res.body)
	}
	var view joinerTicket
	res.json(t, &view)
	if view.Ticket.Number != 3 {
		t.Fatalf("status page ticket = %+v", view.Ticket)
	}
	if listed := e.getTicket(e.host, tk.ID); !listed.AddedByMember || listed.Number != 3 {
		t.Fatalf("listed = %+v", listed)
	}
}

func TestWalkInRetryReplaysTheSameTicket(t *testing.T) {
	e := newMemberEnv(t)
	key := uuid.NewString()
	body := map[string]any{"display_name": "Karim"}
	first := e.walkIn(e.staff, e.q.ID, key, body)
	again := e.walkIn(e.staff, e.q.ID, key, body)
	if first.status != http.StatusCreated || again.status != http.StatusOK {
		t.Fatalf("statuses %d, %d", first.status, again.status)
	}
	var a, b walkInResponse
	first.json(t, &a)
	again.json(t, &b)
	if a.Ticket.ID != b.Ticket.ID || a.StatusURL != b.StatusURL || a.Version != b.Version {
		t.Fatalf("first %+v retry %+v", a, b)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_joined'`, e.q.ID); n != 1 {
		t.Fatalf("events = %d", n)
	}

	e.wantProblem(e.walkIn(e.staff, e.q.ID, key, map[string]any{"display_name": "Other"}), http.StatusUnprocessableEntity, "idempotency_key_reused")
	e.wantProblem(e.walkIn(e.manager, e.q.ID, key, body), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets after reuse = %d", n)
	}
}

func TestWalkInRetryAfterPermissionLossIsRefused(t *testing.T) {
	e := newMemberEnv(t)
	key := uuid.NewString()
	body := map[string]any{"display_name": "Karim"}
	e.walkIn(e.staff, e.q.ID, key, body)
	if _, err := e.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`); err != nil {
		t.Fatal(err)
	}
	e.wantProblem(e.walkIn(e.staff, e.q.ID, key, body), http.StatusForbidden, "forbidden")
	if _, err := e.pool.Exec(context.Background(), `DELETE FROM queue_member WHERE queue_id = $1 AND user_id = $2`, e.q.ID, e.staff); err != nil {
		t.Fatal(err)
	}
	e.wantProblem(e.walkIn(e.staff, e.q.ID, key, body), http.StatusNotFound, "not_found")
}

func TestWalkInAfterJoinWithTheSameKeyIsRefused(t *testing.T) {
	e := newMemberEnv(t)
	key := uuid.NewString()
	if res := e.join(e.q.Slug, key, map[string]any{"display_name": "Rahim"}); res.status != http.StatusCreated {
		t.Fatalf("join status = %d", res.status)
	}
	e.wantProblem(e.walkIn(e.staff, e.q.ID, key, map[string]any{"display_name": "Rahim"}), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_joined'`, e.q.ID); n != 1 {
		t.Fatalf("events = %d", n)
	}
}

func TestWalkInAcceptedWhilePausedOrClosed(t *testing.T) {
	e := newMemberEnv(t)
	for _, state := range []access.QueueState{access.QueuePaused, access.QueueClosed} {
		e.setState(e.q.ID, state)
		got := e.added(e.host, "Karim "+string(state))
		if got.Ticket.State != stateWaiting {
			t.Fatalf("%s: state = %s", state, got.Ticket.State)
		}
	}
}

func TestWalkInHonoursCapAndActiveLimit(t *testing.T) {
	e := newMemberEnv(t)
	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET cap = 2 WHERE id = $1`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	e.added(e.staff, "One")
	e.added(e.staff, "Two")
	e.wantProblem(e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Three"}), http.StatusConflict, "queue_full")
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_joined'`, e.q.ID); n != 2 {
		t.Fatalf("events = %d", n)
	}

	e2 := newMemberEnv(t)
	if _, err := e2.pool.Exec(context.Background(), `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key)
SELECT $1, 1, n, 'Bulk', sha256(n::text::bytea), n * 1024 FROM generate_series(1, $2) n`, e2.q.ID, queuecmd.MaxActiveTickets); err != nil {
		t.Fatal(err)
	}
	e2.wantProblem(e2.walkIn(e2.staff, e2.q.ID, uuid.NewString(), map[string]any{"display_name": "Late"}), http.StatusConflict, "queue_full")
}

func TestWalkInValidation(t *testing.T) {
	e := newMemberEnv(t)
	cases := []struct {
		name   string
		body   any
		status int
		code   string
	}{
		{"blank", map[string]any{"display_name": "   "}, 422, "validation_failed"},
		{"missing", map[string]any{}, 422, "validation_failed"},
		{"41 characters", map[string]any{"display_name": strings.Repeat("a", 41)}, 422, "validation_failed"},
		{"phone", map[string]any{"display_name": "Karim", "phone": "+8801712345678"}, 422, "validation_failed"},
		{"unknown field", map[string]any{"display_name": "Karim", "x": 1}, 422, "validation_failed"},
		{"malformed", "{", 400, "malformed_request"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e.wantProblem(e.walkIn(e.staff, e.q.ID, uuid.NewString(), c.body), c.status, c.code)
		})
	}
	e.wantProblem(e.walkIn(e.staff, e.q.ID, "", map[string]any{"display_name": "Karim"}), 400, "idempotency_key_required")
	e.wantProblem(e.walkIn(e.staff, e.q.ID, "nope", map[string]any{"display_name": "Karim"}), 400, "idempotency_key_required")
	e.wantProblem(e.walkIn(uuid.Nil, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim"}), 401, "unauthenticated")
	e.added(e.staff, strings.Repeat("ম", 40))
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets = %d", n)
	}
}

func TestWalkInAccessRules(t *testing.T) {
	e := newMemberEnv(t)
	body := map[string]any{"display_name": "Karim"}
	e.wantProblem(e.walkIn(e.stranger, e.q.ID, uuid.NewString(), body), http.StatusNotFound, "not_found")
	e.wantProblem(e.walkIn(e.host, 999999, uuid.NewString(), body), http.StatusNotFound, "not_found")

	if _, err := e.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`); err != nil {
		t.Fatal(err)
	}
	p := e.wantProblem(e.walkIn(e.staff, e.q.ID, uuid.NewString(), body), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.TicketOperate {
		t.Fatalf("required_permission = %q", p.RequiredPermission)
	}
	e.added(e.manager, "Karim")

	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET deleted_at = now(), state = 'closed' WHERE id = $1`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	e.wantProblem(e.walkIn(e.host, e.q.ID, uuid.NewString(), body), http.StatusNotFound, "not_found")
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets = %d", n)
	}
}

func TestWalkInBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newMemberEnv(t)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	res := e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim"})
	e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
	if res.header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q", res.header.Get("Retry-After"))
	}
}

func TestWalkInTokenStaysPrivate(t *testing.T) {
	e := newMemberEnv(t)
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core).Sugar()
	requireUser := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, _ := uuid.Parse(r.Header.Get(testUserHeader))
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), auth.Principal{User: repo.AppUser{ID: id}})))
		})
	}
	r := chi.NewRouter()
	r.Use(httpx.RequestLogger(logger, ticketPath))
	r.Route("/api/v1", NewMemberHandler(e.svc, requireUser, logger).Routes)

	key := uuid.NewString()
	body := map[string]any{"display_name": "Karim"}
	res := e.walkInOn(r, e.staff, e.q.ID, key, body)
	again := e.walkInOn(r, e.staff, e.q.ID, key, body)
	if res.status != http.StatusCreated || again.status != http.StatusOK {
		t.Fatalf("statuses %d, %d", res.status, again.status)
	}
	var got walkInResponse
	res.json(t, &got)
	token := e.tokenOf(got.StatusURL)
	if logs.Len() == 0 {
		t.Fatal("no log entries captured")
	}
	for _, entry := range logs.All() {
		if line := entry.Message + fmt.Sprint(entry.ContextMap()); strings.Contains(line, token) {
			t.Errorf("log entry contains the token: %s", line)
		}
	}
	if n := e.count(`SELECT count(*) FROM idempotency_record WHERE scope = $1 AND response_body IS NULL AND response_status = 201`, fmt.Sprintf("walkin:%d", e.q.ID)); n != 1 {
		t.Fatalf("records without a body = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM idempotency_record WHERE to_jsonb(idempotency_record)::text LIKE '%' || $1 || '%'`, token); n != 0 {
		t.Fatalf("records holding the token = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE payload::text LIKE '%' || $1 || '%'`, token); n != 0 {
		t.Fatalf("events holding the token = %d", n)
	}
}
