package account

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/history"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/invitation"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

const (
	appURL        = "https://app.example.test"
	accessCookie  = "__Host-qa_at"
	refreshCookie = "__Secure-qa_rt"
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
	id      uuid.UUID
	email   string
	access  string
	refresh string
}

type queueInfo struct {
	ID      int64  `json:"id"`
	Slug    string `json:"slug"`
	Version int64  `json:"version"`
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := pgtest.New(t)
	logger := zap.NewNop().Sugar()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	authService, err := auth.NewService(auth.NewStore(pool), nil, auth.NewSigner(key, "test", "quezen", "quezen"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	origins, err := httpx.NewOrigins(appURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	ah := auth.NewHandler(authService, origins, logger)
	store := postgresql.NewStore(pool)
	validate := httpx.NewValidator()
	limiter := ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Minute)
	tickets := ticket.NewService(store, appURL, bytes.Repeat([]byte{7}, 32))

	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		ah.Routes(r)
		NewHandler(NewService(store), ah.RequireUser, ah.ClearTokenCookies, logger).Routes(r)
		queue.NewHandler(queue.NewService(store, appURL), ah.RequireUser, validate, logger).Routes(r)
		member.NewHandler(member.NewService(store), ah.RequireUser, validate, logger).Routes(r)
		invitation.NewHandler(invitation.NewService(store), ah.RequireUser, validate, logger).Routes(r)
		counter.NewHandler(counter.NewService(store), ah.RequireUser, logger).Routes(r)
		history.NewHandler(history.NewService(store), ah.RequireUser, logger).Routes(r)
		ticket.NewHandler(tickets, logger, limiter, limiter).WithAuth(ah.OptionalUser, ah.RequireUser).Routes(r)
		ticket.NewMemberHandler(tickets, ah.RequireUser, logger).Routes(r)
	})
	return &env{t: t, pool: pool, router: r}
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func (r result) into(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		t.Fatalf("decode %q: %v", r.body, err)
	}
}

func (r result) want(t *testing.T, status int, code string) httpx.Problem {
	t.Helper()
	if r.status != status {
		t.Fatalf("status = %d, want %d; body %s", r.status, status, r.body)
	}
	var p httpx.Problem
	if code != "" {
		r.into(t, &p)
		if p.Code != code {
			t.Fatalf("code = %q, want %q", p.Code, code)
		}
	}
	return p
}

func (r result) cookie(name string) *http.Cookie {
	for _, c := range (&http.Response{Header: r.header}).Cookies() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

func (e *env) send(req *http.Request) result {
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *env) do(p *person, method, path string, body any) result {
	e.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			e.t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(raw))
	req.Header.Set(queuecmd.IdempotencyHeader, uuid.NewString())
	req.Header.Set("Origin", appURL)
	if p != nil {
		req.AddCookie(&http.Cookie{Name: accessCookie, Value: p.access})
	}
	return e.send(req)
}

func (e *env) ok(p *person, method, path string, body, out any) {
	e.t.Helper()
	res := e.do(p, method, path, body)
	if res.status >= 300 {
		e.t.Fatalf("%s %s = %d %s", method, path, res.status, res.body)
	}
	if out != nil {
		res.into(e.t, out)
	}
}

func (e *env) refresh(token string) result {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/refresh", nil)
	req.Header.Set("Origin", appURL)
	req.AddCookie(&http.Cookie{Name: refreshCookie, Value: token})
	return e.send(req)
}

func (e *env) person(name string) *person {
	e.t.Helper()
	ctx := context.Background()
	q := repo.New(e.pool)
	p := &person{id: uuid.Must(uuid.NewV7())}
	p.email = fmt.Sprintf("%s-%s@example.test", strings.ToLower(name), p.id)
	if _, err := q.CreateUser(ctx, repo.CreateUserParams{ID: p.id, Email: p.email, DisplayName: name}); err != nil {
		e.t.Fatal(err)
	}
	session, err := q.CreateAuthSession(ctx, repo.CreateAuthSessionParams{UserID: p.id, ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		e.t.Fatal(err)
	}
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	raw := base64.RawURLEncoding.EncodeToString(b)
	hash := sha256.Sum256([]byte(raw))
	if err := q.CreateRefreshToken(ctx, repo.CreateRefreshTokenParams{SessionID: session.ID, TokenHash: hash[:], ExpiresAt: session.ExpiresAt}); err != nil {
		e.t.Fatal(err)
	}
	res := e.refresh(raw)
	if res.status != http.StatusOK {
		e.t.Fatalf("sign in = %d %s", res.status, res.body)
	}
	p.access, p.refresh = res.cookie(accessCookie).Value, res.cookie(refreshCookie).Value
	return p
}

func (e *env) queue(host *person, name string) queueInfo {
	e.t.Helper()
	var q queueInfo
	e.ok(host, http.MethodPost, "/queues", map[string]any{"name": name}, &q)
	return q
}

func (e *env) invite(host, guest *person, queueID int64, role string) {
	e.t.Helper()
	e.ok(host, http.MethodPost, fmt.Sprintf("/queues/%d/invitations", queueID), map[string]any{"email": guest.email, "role": role}, nil)
	var mine struct {
		Invitations []struct {
			ID int64 `json:"id"`
		} `json:"invitations"`
	}
	e.ok(guest, http.MethodGet, "/me/invitations", nil, &mine)
	if len(mine.Invitations) != 1 {
		e.t.Fatalf("invitations = %d, want 1", len(mine.Invitations))
	}
	e.ok(guest, http.MethodPost, fmt.Sprintf("/me/invitations/%d/accept", mine.Invitations[0].ID), nil, nil)
}

func (e *env) seat(p *person, queueID int64) {
	e.t.Helper()
	id := e.one("SELECT min(id) FROM counter WHERE queue_id = $1", queueID)
	e.ok(p, http.MethodPost, fmt.Sprintf("/queues/%d/counters/%d/join", queueID, id), nil, nil)
}

func (e *env) join(p *person, q queueInfo, name string) string {
	e.t.Helper()
	var out struct {
		Token string `json:"token"`
	}
	e.ok(p, http.MethodPost, "/public/queues/"+q.Slug+"/tickets", map[string]any{"display_name": name}, &out)
	return out.Token
}

func (e *env) callNext(p *person, queueID int64) int64 {
	e.t.Helper()
	var out struct {
		Ticket struct {
			ID int64 `json:"id"`
		} `json:"ticket"`
	}
	e.ok(p, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", queueID), nil, &out)
	return out.Ticket.ID
}

func (e *env) serve(p *person, queueID, ticketID int64) {
	e.t.Helper()
	e.ok(p, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/serve", queueID, ticketID), nil, nil)
}

func (e *env) one(sql string, args ...any) int64 {
	e.t.Helper()
	var n int64
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) begin() pgx.Tx {
	e.t.Helper()
	tx, err := e.pool.Begin(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func (e *env) txExec(tx pgx.Tx, sql string, args ...any) {
	e.t.Helper()
	if _, err := tx.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) waitBlocked() {
	e.t.Helper()
	for range 1000 {
		if e.one("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	e.t.Fatal("the request never waited for a lock")
}

func (e *env) deleteInBackground(p *person) <-chan result {
	done := make(chan result, 1)
	go func() { done <- e.do(p, http.MethodDelete, "/me", nil) }()
	e.waitBlocked()
	return done
}

func (e *env) stillThere(p *person, queues ...queueInfo) {
	e.t.Helper()
	if n := e.one("SELECT count(*) FROM app_user WHERE id = $1", p.id); n != 1 {
		e.t.Fatal("the account is gone")
	}
	for _, q := range queues {
		if n := e.one("SELECT count(*) FROM queue WHERE id = $1 AND version = $2", q.ID, q.Version); n != 1 {
			e.t.Fatalf("queue %d is gone or changed", q.ID)
		}
	}
}

func TestDeleteRemovesHostedQueuesAndJoinerData(t *testing.T) {
	e := newEnv(t)
	host, staff := e.person("Host"), e.person("Staff")
	mine, old, other := e.queue(host, "Mine"), e.queue(host, "Old"), e.queue(staff, "Other")
	e.invite(host, staff, mine.ID, "staff")
	e.seat(staff, mine.ID)
	token := e.join(nil, mine, "Ana")
	e.join(nil, mine, "Ben")
	e.join(nil, mine, "Cy")
	e.serve(staff, mine.ID, e.callNext(staff, mine.ID))
	called := e.callNext(staff, mine.ID)
	e.ok(staff, http.MethodPost, fmt.Sprintf("/queues/%d/tickets", mine.ID), map[string]any{"display_name": "Dee", "phone": "+8801712345678"}, nil)
	e.ok(host, http.MethodPost, fmt.Sprintf("/queues/%d/invitations", mine.ID), map[string]any{"email": "someone@example.test", "role": "staff"}, nil)
	e.exec(`INSERT INTO push_subscription (ticket_id, endpoint, p256dh, auth) VALUES ($1, 'https://push.example.test/1', $2, $3)`, called, make([]byte, 65), make([]byte, 16))
	e.exec(`INSERT INTO notification_job (ticket_id, event_id, trigger, channel, idem_key, status, finished_at) SELECT $1, max(id), 'called', 'web_push', 'k', 'sent', now() FROM queue_event WHERE queue_id = $2`, called, mine.ID)
	e.join(nil, old, "Eve")
	e.ok(host, http.MethodDelete, fmt.Sprintf("/queues/%d", old.ID), nil, nil)
	e.join(nil, other, "Fay")
	e.seat(staff, other.ID)
	e.callNext(staff, other.ID)
	answers := "SELECT count(*) FROM idempotency_record WHERE response_body::text LIKE '%' || $1::text || '%'"
	if e.one(answers, "Ana") == 0 || e.one(answers, "Fay") == 0 {
		t.Fatal("the setup stored no answers with joiner names")
	}

	res := e.do(host, http.MethodDelete, "/me", nil)
	if res.status != http.StatusNoContent || len(res.body) != 0 {
		t.Fatalf("delete = %d %s", res.status, res.body)
	}
	for _, name := range []string{accessCookie, refreshCookie} {
		if c := res.cookie(name); c == nil || c.MaxAge >= 0 {
			t.Fatalf("cookie %s was not cleared: %+v", name, c)
		}
	}

	hosted := []int64{mine.ID, old.ID}
	for _, table := range []string{"queue_member", "queue_invitation", "ticket", "queue_event", "channel_setting", "counter", "counter_member"} {
		if n := e.one("SELECT count(*) FROM "+table+" WHERE queue_id = ANY ($1)", hosted); n != 0 {
			t.Errorf("%s rows left = %d", table, n)
		}
	}
	for table, sql := range map[string]string{
		"queue":             "SELECT count(*) FROM queue WHERE id <> $1",
		"push_subscription": "SELECT count(*) FROM push_subscription WHERE $1 > 0",
		"notification_job":  "SELECT count(*) FROM notification_job WHERE $1 > 0",
	} {
		if n := e.one(sql, other.ID); n != 0 {
			t.Errorf("%s rows left = %d", table, n)
		}
	}
	for table, column := range map[string]string{"app_user": "id", "user_identity": "user_id", "auth_session": "user_id", "user_platform_role": "user_id"} {
		if n := e.one("SELECT count(*) FROM "+table+" WHERE "+column+" = $1", host.id); n != 0 {
			t.Errorf("%s rows left = %d", table, n)
		}
	}
	for _, name := range []string{"Ana", "Ben", "Cy", "Dee", "8801712345678"} {
		if n := e.one(answers, name); n != 0 {
			t.Errorf("stored answers with %q = %d", name, n)
		}
	}
	if n := e.one("SELECT count(*) FROM idempotency_record WHERE scope = ANY ($1)", []string{"user:" + host.id.String(), fmt.Sprintf("join:%d", mine.ID), fmt.Sprintf("join:%d", old.ID), fmt.Sprintf("walkin:%d", mine.ID)}); n != 0 {
		t.Errorf("stored answers of the account and its queues = %d", n)
	}
	if e.one(answers, "Fay") == 0 {
		t.Error("a stored answer about another queue was deleted")
	}

	e.do(nil, http.MethodGet, "/public/queues/"+mine.Slug, nil).want(t, http.StatusNotFound, "not_found")
	e.do(nil, http.MethodGet, "/public/queues/"+old.Slug, nil).want(t, http.StatusNotFound, "not_found")
	e.do(nil, http.MethodGet, "/tickets/"+token, nil).want(t, http.StatusNotFound, "not_found")
	e.do(staff, http.MethodGet, fmt.Sprintf("/queues/%d", mine.ID), nil).want(t, http.StatusNotFound, "not_found")
	e.ok(staff, http.MethodGet, fmt.Sprintf("/queues/%d/dashboard", other.ID), nil, nil)

	e.do(host, http.MethodGet, "/me", nil).want(t, http.StatusUnauthorized, "unauthenticated")
	e.do(host, http.MethodDelete, "/me", nil).want(t, http.StatusUnauthorized, "unauthenticated")
	e.refresh(host.refresh).want(t, http.StatusUnauthorized, "refresh_invalid")
}

func TestDeleteLeavesOtherPeoplesQueues(t *testing.T) {
	e := newEnv(t)
	host, helper := e.person("Host"), e.person("Helper")
	q, gone, visited := e.queue(host, "Shop"), e.queue(host, "Gone"), e.queue(host, "Visited")
	e.invite(host, helper, q.ID, "manager")
	e.invite(host, helper, gone.ID, "staff")
	e.ok(host, http.MethodDelete, fmt.Sprintf("/queues/%d", gone.ID), nil, nil)
	e.seat(helper, q.ID)
	e.join(nil, q, "Ana")
	served := e.callNext(helper, q.ID)
	e.serve(helper, q.ID, served)
	e.join(nil, visited, "Ben")
	token := e.join(helper, visited, "Helper")
	e.join(nil, visited, "Cy")
	e.ok(host, http.MethodPost, fmt.Sprintf("/queues/%d/invitations", visited.ID), map[string]any{"email": strings.ToUpper(helper.email), "role": "staff"}, nil)
	before := e.one("SELECT version FROM queue WHERE id = $1", q.ID)
	visitedBefore := e.one("SELECT version FROM queue WHERE id = $1", visited.ID)

	e.do(helper, http.MethodDelete, "/me", nil).want(t, http.StatusNoContent, "")

	if after := e.one("SELECT version FROM queue WHERE id = $1", q.ID); after != before+1 {
		t.Fatalf("version = %d, want %d", after, before+1)
	}
	if n := e.one(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND version = $2 AND type = 'member_removed' AND actor_type = 'user' AND actor_user_id IS NULL AND (payload ->> 'left')::boolean`, q.ID, before+1); n != 1 {
		t.Fatalf("member_removed events = %d, want 1", n)
	}
	if n := e.one("SELECT count(*) FROM queue_member WHERE user_id = $1", helper.id); n != 0 {
		t.Fatalf("memberships left = %d", n)
	}
	if n := e.one("SELECT count(*) FROM queue WHERE id = $1 AND deleted_at IS NOT NULL", gone.ID); n != 1 {
		t.Fatal("another host's deleted queue was changed")
	}

	var view struct {
		Ticket struct {
			State       string `json:"state"`
			PeopleAhead int    `json:"people_ahead"`
		} `json:"ticket"`
	}
	e.ok(nil, http.MethodGet, "/tickets/"+token, nil, &view)
	if view.Ticket.State != "waiting" || view.Ticket.PeopleAhead != 1 {
		t.Fatalf("ticket after its account was deleted = %+v", view.Ticket)
	}
	if n := e.one("SELECT count(*) FROM ticket WHERE queue_id = $1 AND display_name = 'Helper' AND user_id IS NULL", visited.ID); n != 1 {
		t.Fatal("the ticket did not become a guest ticket")
	}
	if after := e.one("SELECT version FROM queue WHERE id = $1", visited.ID); after != visitedBefore {
		t.Fatalf("version of the queue they waited in = %d, want %d", after, visitedBefore)
	}

	var detail struct {
		EndedBy  any `json:"ended_by"`
		Timeline []struct {
			Actor struct {
				Type        string  `json:"type"`
				UserID      *string `json:"user_id"`
				DisplayName *string `json:"display_name"`
			} `json:"actor"`
		} `json:"timeline"`
	}
	e.ok(host, http.MethodGet, fmt.Sprintf("/queues/%d/history/%d", q.ID, served), nil, &detail)
	last := detail.Timeline[len(detail.Timeline)-1].Actor
	if detail.EndedBy != nil || last.Type != "user" || last.UserID != nil || last.DisplayName != nil {
		t.Fatalf("history still names the account: %+v", detail)
	}

	if n := e.one("SELECT count(*) FROM queue_invitation WHERE lower(email) = lower($1) AND status <> 'pending'", helper.email); n != 0 {
		t.Fatalf("answered invitations left = %d", n)
	}
	if n := e.one("SELECT count(*) FROM queue_invitation WHERE lower(email) = lower($1) AND status = 'pending'", helper.email); n != 1 {
		t.Fatalf("pending invitations = %d, want 1", n)
	}
}

func TestDeleteWaitsForTheLastTicketAtACounter(t *testing.T) {
	e := newEnv(t)
	host, helper := e.person("Host"), e.person("Helper")
	shop, own := e.queue(host, "Corner Shop"), e.queue(helper, "Own")
	e.invite(host, helper, shop.ID, "staff")
	e.seat(helper, shop.ID)
	e.join(nil, shop, "Ana")
	id := e.callNext(helper, shop.ID)

	shop.Version = e.one("SELECT version FROM queue WHERE id = $1", shop.ID)
	res := e.do(helper, http.MethodDelete, "/me", nil)
	if p := res.want(t, http.StatusConflict, "counter_busy"); !strings.Contains(p.Detail, `"Corner Shop"`) {
		t.Fatalf("detail = %q does not name the queue", p.Detail)
	}
	if res.cookie(accessCookie) != nil || res.cookie(refreshCookie) != nil {
		t.Fatal("a refused delete changed the cookies")
	}
	e.stillThere(helper, shop, own)
	e.ok(helper, http.MethodGet, "/me", nil, nil)

	e.serve(helper, shop.ID, id)
	e.do(helper, http.MethodDelete, "/me", nil).want(t, http.StatusNoContent, "")
}

func TestDeleteAnswersBusyWhileAQueueIsLocked(t *testing.T) {
	e := newEnv(t)
	host := e.person("Host")
	q := e.queue(host, "Mine")
	tx := e.begin()
	e.txExec(tx, "SELECT 1 FROM queue WHERE id = $1 FOR UPDATE", q.ID)

	res := e.do(host, http.MethodDelete, "/me", nil)
	res.want(t, http.StatusServiceUnavailable, "queue_busy")
	if res.header.Get("Retry-After") != "1" || res.cookie(accessCookie) != nil {
		t.Fatalf("headers = %v", res.header)
	}
	_ = tx.Rollback(context.Background())
	e.stillThere(host, q)
	e.do(host, http.MethodDelete, "/me", nil).want(t, http.StatusNoContent, "")
}

func TestDeleteAnswersBusyWhenAQueueIsAddedMeanwhile(t *testing.T) {
	e := newEnv(t)
	host, other := e.person("Host"), e.person("Other")
	mine, theirs := e.queue(host, "Mine"), e.queue(other, "Theirs")
	tx := e.begin()
	e.txExec(tx, "INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, 'staff')", theirs.ID, host.id)
	done := e.deleteInBackground(host)
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	(<-done).want(t, http.StatusServiceUnavailable, "queue_busy")
	e.stillThere(host, mine, theirs)
	e.do(host, http.MethodDelete, "/me", nil).want(t, http.StatusNoContent, "")
	e.stillThere(other)
}

func TestDeleteRefusesAnAccountDisabledMeanwhile(t *testing.T) {
	e := newEnv(t)
	host := e.person("Host")
	q := e.queue(host, "Mine")
	tx := e.begin()
	e.txExec(tx, "UPDATE app_user SET status = 'disabled' WHERE id = $1", host.id)
	done := e.deleteInBackground(host)
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	(<-done).want(t, http.StatusUnauthorized, "account_disabled")
	e.stillThere(host, q)
}

func TestDeleteTwiceAtOnce(t *testing.T) {
	e := newEnv(t)
	host := e.person("Host")
	q := e.queue(host, "Mine")
	tx := e.begin()
	e.txExec(tx, "SELECT 1 FROM queue WHERE id = $1 FOR UPDATE", q.ID)
	first := e.deleteInBackground(host)
	second := make(chan result, 1)
	go func() { second <- e.do(host, http.MethodDelete, "/me", nil) }()
	for e.one("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") < 2 {
		time.Sleep(time.Millisecond)
	}
	_ = tx.Rollback(context.Background())
	got := map[int]int{(<-first).status: 1}
	got[(<-second).status]++
	if got[http.StatusNoContent] != 1 || got[http.StatusUnauthorized] != 1 {
		t.Fatalf("statuses = %v, want one 204 and one 401", got)
	}
}

func TestDeleteAnswersBusyOnADeadlock(t *testing.T) {
	e := newEnv(t)
	host, other := e.person("Host"), e.person("Other")
	mine, theirs := e.queue(host, "Mine"), e.queue(other, "Theirs")
	e.join(host, theirs, "Host")
	theirs.Version = e.one("SELECT version FROM queue WHERE id = $1", theirs.ID)
	tx := e.begin()
	e.txExec(tx, "SET LOCAL deadlock_timeout = '30s'")
	e.txExec(tx, "SELECT 1 FROM ticket WHERE user_id = $1 FOR UPDATE", host.id)
	done := e.deleteInBackground(host)
	e.txExec(tx, "SELECT 1 FROM app_user WHERE id = $1 FOR UPDATE", host.id)
	(<-done).want(t, http.StatusServiceUnavailable, "queue_busy")
	_ = tx.Rollback(context.Background())
	e.stillThere(host, mine, theirs)
}

func TestDeleteNeedsASignedInUserAndTheAppsOrigin(t *testing.T) {
	e := newEnv(t)
	host := e.person("Host")
	e.do(nil, http.MethodDelete, "/me", nil).want(t, http.StatusUnauthorized, "unauthenticated")

	req := httptest.NewRequest(http.MethodDelete, "/api/v1/me", nil)
	req.AddCookie(&http.Cookie{Name: accessCookie, Value: host.access})
	e.send(req).want(t, http.StatusForbidden, "origin_mismatch")
	e.stillThere(host)

	req = httptest.NewRequest(http.MethodDelete, "/api/v1/me", nil)
	req.Header.Set("Authorization", "Bearer "+host.access)
	e.send(req).want(t, http.StatusNoContent, "")
}
