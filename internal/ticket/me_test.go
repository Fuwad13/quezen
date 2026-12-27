package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const testAuthHeader = "X-Test-Auth"

func fakeAuth(pool *pgxpool.Pool, required bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if code := r.Header.Get(testAuthHeader); code != "" {
				_ = httpx.WriteProblem(w, r, http.StatusUnauthorized, code, "Sign-in required")
				return
			}
			raw := r.Header.Get(testUserHeader)
			if raw == "" {
				if required {
					_ = httpx.WriteProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			u, err := repo.New(pool).GetUserByID(r.Context(), uuid.MustParse(raw))
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), auth.Principal{User: u})))
		})
	}
}

type caller struct {
	user *repo.AppUser
	ip   string
	auth string
}

func (e *env) user(name string) *repo.AppUser {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	u, err := repo.New(e.pool).CreateUser(context.Background(), repo.CreateUserParams{
		ID:          id,
		Email:       id.String() + "@example.test",
		DisplayName: name,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return &u
}

func (e *env) doAs(c caller, method, path, key string, body any) result {
	e.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			e.t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(raw))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if c.user != nil {
		req.Header.Set(testUserHeader, c.user.ID.String())
	}
	if c.auth != "" {
		req.Header.Set(testAuthHeader, c.auth)
	}
	if c.ip != "" {
		req.RemoteAddr = c.ip + ":1234"
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *env) joinAs(u *repo.AppUser, slug, key string, body any) result {
	return e.doAs(caller{user: u}, http.MethodPost, "/public/queues/"+slug+"/tickets", key, body)
}

func (e *env) joinedAs(u *repo.AppUser, slug string) joinResponse {
	e.t.Helper()
	res := e.joinAs(u, slug, uuid.NewString(), map[string]any{})
	if res.status != http.StatusCreated {
		e.t.Fatalf("join status = %d, body %s", res.status, res.body)
	}
	var out joinResponse
	res.json(e.t, &out)
	return out
}

func (e *env) myTickets(u *repo.AppUser) []joinerTicket {
	e.t.Helper()
	res := e.doAs(caller{user: u}, http.MethodGet, "/me/tickets", "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("list status = %d, body %s", res.status, res.body)
	}
	if !bytes.Contains(res.body, []byte(`"items":[`)) {
		e.t.Fatalf("items is not an array: %s", res.body)
	}
	var out myTicketList
	res.json(e.t, &out)
	return out.Items
}

func (e *env) storedTicket(token string) (name string, userID *uuid.UUID) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(), `SELECT display_name, user_id FROM ticket WHERE token_hash = $1`, hashToken(token)).Scan(&name, &userID); err != nil {
		e.t.Fatal(err)
	}
	return name, userID
}

func TestSignedInJoin(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	long := strings.Repeat("a", 39) + " " + strings.Repeat("b", 40)
	u := e.user(long)

	res := e.joinAs(u, q.Slug, uuid.NewString(), map[string]any{})
	if res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var got joinResponse
	res.json(t, &got)
	if loc := res.header.Get("Location"); loc != ticketPath+got.Token || got.Version != 2 {
		t.Errorf("Location %q version %d", loc, got.Version)
	}
	name, userID := e.storedTicket(got.Token)
	if name != strings.Repeat("a", 39) || userID == nil || *userID != u.ID {
		t.Errorf("stored name %q user %v, want the account name cut to 40 and trimmed", name, userID)
	}
	var actorType string
	var actorUser *uuid.UUID
	if err := e.pool.QueryRow(context.Background(), `
SELECT actor_type, actor_user_id FROM queue_event WHERE queue_id = $1 AND type = 'ticket_joined' AND version = 2`, q.ID).Scan(&actorType, &actorUser); err != nil {
		t.Fatal(err)
	}
	if actorType != "joiner" || actorUser != nil {
		t.Errorf("event actor %q %v, want joiner without a user", actorType, actorUser)
	}

	for _, tc := range []struct {
		name string
		body map[string]any
		want string
	}{
		{"blank name", map[string]any{"display_name": "   "}, "Karim Uddin"},
		{"null name", map[string]any{"display_name": nil}, "Karim Uddin"},
		{"given name", map[string]any{"display_name": " Karim "}, "Karim"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := e.user("Karim Uddin")
			res := e.joinAs(other, q.Slug, uuid.NewString(), tc.body)
			if res.status != http.StatusCreated {
				t.Fatalf("status = %d, body %s", res.status, res.body)
			}
			var out joinResponse
			res.json(t, &out)
			if name, _ := e.storedTicket(out.Token); name != tc.want {
				t.Errorf("stored name %q, want %q", name, tc.want)
			}
		})
	}

	t.Run("guest still needs a name", func(t *testing.T) {
		for _, body := range []any{map[string]any{}, map[string]any{"display_name": " "}} {
			res := e.join(q.Slug, uuid.NewString(), body)
			p := res.problem(t)
			if res.status != http.StatusUnprocessableEntity || p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Code != "required" {
				t.Errorf("status %d body %s", res.status, res.body)
			}
		}
		if _, userID := e.storedTicket(e.joined(q.Slug, "Guest").Token); userID != nil {
			t.Errorf("guest ticket has user %v", userID)
		}
	})
}

func TestSignedInJoinOneActiveTicketPerQueue(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u := e.user("Rahim Mia")
	key := uuid.NewString()
	first := e.joinAs(u, q.Slug, key, map[string]any{})
	if first.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", first.status, first.body)
	}
	var joined joinResponse
	first.json(t, &joined)
	version := e.queueVersion(q.ID)

	res := e.joinAs(u, q.Slug, uuid.NewString(), map[string]any{})
	p := res.problem(t)
	if res.status != http.StatusConflict || p.Code != "already_in_queue" || p.TicketRef != joined.Ticket.Ref {
		t.Fatalf("second join status %d body %s, want already_in_queue with ref %s", res.status, res.body, joined.Ticket.Ref)
	}
	if v := e.queueVersion(q.ID); v != version || e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID) != 1 {
		t.Errorf("version %d (want %d) or extra ticket after already_in_queue", v, version)
	}

	retry := e.joinAs(u, q.Slug, key, map[string]any{})
	var replay joinResponse
	retry.json(t, &replay)
	if retry.status != http.StatusOK || replay.Token != joined.Token {
		t.Errorf("retry status %d token %q, want 200 with the same token", retry.status, replay.Token)
	}

	e.setState(q.ID, access.QueuePaused)
	if res := e.joinAs(u, q.Slug, uuid.NewString(), map[string]any{}); res.status != http.StatusConflict || res.problem(t).Code != "already_in_queue" {
		t.Errorf("paused queue: status %d body %s, want already_in_queue first", res.status, res.body)
	}
	e.setState(q.ID, access.QueueOpen)

	other := e.queue(0)
	if res := e.joinAs(u, other.Slug, uuid.NewString(), map[string]any{}); res.status != http.StatusCreated {
		t.Errorf("join in another queue: status %d body %s", res.status, res.body)
	}

	e.left(joined.Token)
	if res := e.joinAs(u, q.Slug, uuid.NewString(), map[string]any{}); res.status != http.StatusCreated {
		t.Errorf("join after leaving: status %d body %s", res.status, res.body)
	}
}

func TestSignedInJoinKeyBelongsToTheCaller(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u, other := e.user("Rahim Mia"), e.user("Karim Uddin")
	key := uuid.NewString()
	body := map[string]any{"display_name": "Rahim"}
	if res := e.joinAs(u, q.Slug, key, body); res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	for name, res := range map[string]result{
		"other account": e.joinAs(other, q.Slug, key, body),
		"guest":         e.join(q.Slug, key, body),
	} {
		if res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "idempotency_key_reused" {
			t.Errorf("%s: status %d body %s", name, res.status, res.body)
		}
	}

	guestKey := uuid.NewString()
	if res := e.join(q.Slug, guestKey, body); res.status != http.StatusCreated {
		t.Fatalf("guest status = %d, body %s", res.status, res.body)
	}
	if res := e.joinAs(other, q.Slug, guestKey, body); res.status != http.StatusUnprocessableEntity || res.problem(t).Code != "idempotency_key_reused" {
		t.Errorf("account reusing a guest key: status %d body %s", res.status, res.body)
	}
}

func TestSignedInJoinsRace(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u := e.user("Rahim Mia")
	const n = 8
	statuses := make(chan int, n)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			statuses <- e.joinAs(u, q.Slug, uuid.NewString(), map[string]any{}).status
		})
	}
	wg.Wait()
	close(statuses)
	counts := map[int]int{}
	for s := range statuses {
		counts[s]++
	}
	if counts[http.StatusCreated] != 1 || counts[http.StatusConflict] != n-1 {
		t.Errorf("statuses %v, want one 201 and the rest 409", counts)
	}
	if c := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID); c != 1 {
		t.Errorf("%d tickets", c)
	}
}

func TestSignedInJoinLimitsPerAccount(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil,
		joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 1),
		joinRule(ratelimiter.JoinQueue, ratelimiter.User, 1),
	))
	q := e.queue(0)
	u := e.user("Rahim Mia")
	path := "/public/queues/" + q.Slug + "/tickets"
	if res := e.doAs(caller{user: u, ip: "198.51.100.1"}, http.MethodPost, path, uuid.NewString(), map[string]any{}); res.status != http.StatusCreated {
		t.Fatalf("first join: status %d body %s", res.status, res.body)
	}
	res := e.doAs(caller{user: u, ip: "198.51.100.2"}, http.MethodPost, path, uuid.NewString(), map[string]any{})
	if res.status != http.StatusTooManyRequests || res.problem(t).Code != "rate_limited" || res.header.Get("Retry-After") == "" {
		t.Errorf("same account from another IP: status %d body %s", res.status, res.body)
	}
	if res := e.doAs(caller{ip: "198.51.100.3"}, http.MethodPost, path, uuid.NewString(), map[string]any{"display_name": "Guest"}); res.status != http.StatusCreated {
		t.Errorf("guest from a third IP: status %d body %s", res.status, res.body)
	}
}

func TestSignedInJoinTotalPerAccount(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil, joinRule(ratelimiter.JoinTotal, ratelimiter.User, 1)))
	a, b := e.queue(0), e.queue(0)
	u := e.user("Rahim Mia")
	first := e.doAs(caller{user: u, ip: "198.51.100.1"}, http.MethodPost, "/public/queues/"+a.Slug+"/tickets", uuid.NewString(), map[string]any{})
	if first.status != http.StatusCreated {
		t.Fatalf("first join: status %d body %s", first.status, first.body)
	}
	second := e.doAs(caller{user: u, ip: "198.51.100.2"}, http.MethodPost, "/public/queues/"+b.Slug+"/tickets", uuid.NewString(), map[string]any{})
	if second.status != http.StatusTooManyRequests || second.problem(t).Code != "rate_limited" {
		t.Errorf("same account, other queue and IP: status %d body %s", second.status, second.body)
	}
}

func TestJoinCredentialErrors(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	for _, code := range []string{"unauthenticated", "token_expired", "account_disabled"} {
		res := e.doAs(caller{auth: code}, http.MethodPost, "/public/queues/"+q.Slug+"/tickets", uuid.NewString(), map[string]any{"display_name": "A"})
		if res.status != http.StatusUnauthorized || res.problem(t).Code != code {
			t.Errorf("%s: status %d body %s", code, res.status, res.body)
		}
	}
	if c := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, q.ID); c != 0 {
		t.Errorf("%d tickets after refused credentials", c)
	}
}

func TestMyTicketsList(t *testing.T) {
	e := newEnv(t)
	u, other := e.user("Rahim Mia"), e.user("Karim Uddin")
	if got := e.myTickets(u); len(got) != 0 {
		t.Fatalf("empty list = %+v", got)
	}

	qa, qb, qc, qd, qe := e.queue(0), e.queue(0), e.queue(0), e.queue(0), e.queue(0)
	a := e.joinedAs(u, qa.Slug)
	b := e.joinedAs(u, qb.Slug)
	e.setTicket(b.Token, stateCalled)
	ended := e.joinedAs(u, qc.Slug)
	e.setTicket(ended.Token, "served")
	e.joinedAs(other, qa.Slug)
	e.joined(qa.Slug, "Guest")
	gone := e.joinedAs(u, qd.Slug)
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, qd.ID); err != nil {
		t.Fatal(err)
	}
	c := e.joinedAs(u, qe.Slug)

	got := e.myTickets(u)
	var refs []string
	for _, it := range got {
		refs = append(refs, it.Ticket.Ref)
	}
	want := []string{c.Ticket.Ref, b.Ticket.Ref, a.Ticket.Ref}
	if fmt.Sprint(refs) != fmt.Sprint(want) {
		t.Fatalf("refs = %v, want %v (newest first, without ended %s or deleted-queue %s tickets)", refs, want, ended.Ticket.Ref, gone.Ticket.Ref)
	}
	if got[1].Ticket.State != stateCalled || got[2].Queue.Slug != qa.Slug || got[2].Version != e.queueVersion(qa.ID) ||
		minutes(got[2].Ticket.Position) != 1 {
		t.Errorf("items = %+v", got)
	}
	if res := e.doAs(caller{}, http.MethodGet, "/me/tickets", "", nil); res.status != http.StatusUnauthorized || res.problem(t).Code != "unauthenticated" {
		t.Errorf("no user: status %d body %s", res.status, res.body)
	}
}

func TestMyTicket(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u, other := e.user("Rahim Mia"), e.user("Karim Uddin")
	mine := e.joinedAs(u, q.Slug)
	theirs := e.joinedAs(other, q.Slug)
	guest := e.joined(q.Slug, "Guest")

	res := e.doAs(caller{user: u}, http.MethodGet, "/me/tickets/"+mine.Ticket.Ref, "", nil)
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var got joinerTicket
	res.json(t, &got)
	want := e.view(mine.Token)
	got.ServerTime, want.ServerTime = time.Time{}, time.Time{}
	if gotJSON, wantJSON := mustJSON(t, got), mustJSON(t, want); gotJSON != wantJSON {
		t.Errorf("view by ref = %+v, want the token view %+v", got, want)
	}

	e.setTicket(mine.Token, "served")
	res = e.doAs(caller{user: u}, http.MethodGet, "/me/tickets/"+mine.Ticket.Ref, "", nil)
	res.json(t, &got)
	if res.status != http.StatusOK || got.Ticket.State != "served" || got.Ticket.EndedAt == nil {
		t.Errorf("ended ticket: status %d body %s", res.status, res.body)
	}

	for name, ref := range map[string]string{
		"other user's":   theirs.Ticket.Ref,
		"guest's":        guest.Ticket.Ref,
		"unknown":        ticketRef(hashToken("unknown")),
		"short":          "abc",
		"not base64url":  strings.Repeat("!", refLen),
		"non-canonical":  mine.Ticket.Ref[:refLen-1] + "B",
		"padded too far": mine.Ticket.Ref + "A",
	} {
		res := e.doAs(caller{user: u}, http.MethodGet, "/me/tickets/"+ref, "", nil)
		if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("%s ref: status %d body %s", name, res.status, res.body)
		}
	}

	if res := e.doAs(caller{}, http.MethodGet, "/me/tickets/"+mine.Ticket.Ref, "", nil); res.status != http.StatusUnauthorized {
		t.Errorf("no user: status %d", res.status)
	}

	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	if res := e.doAs(caller{user: other}, http.MethodGet, "/me/tickets/"+theirs.Ticket.Ref, "", nil); res.status != http.StatusGone || res.problem(t).Code != "queue_deleted" {
		t.Errorf("deleted queue: status %d body %s", res.status, res.body)
	}
}

func (e *env) leaveMine(u *repo.AppUser, ref string) result {
	return e.doAs(caller{user: u}, http.MethodPost, "/me/tickets/"+ref+"/leave", "", nil)
}

func TestLeaveMine(t *testing.T) {
	for _, from := range []string{stateWaiting, stateCalled} {
		t.Run(from, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			u := e.user("Rahim Mia")
			mine := e.joinedAs(u, q.Slug)
			e.setTicket(mine.Token, from)
			version := e.queueVersion(q.ID)

			res := e.leaveMine(u, mine.Ticket.Ref)
			var got joinerTicket
			res.json(t, &got)
			if res.status != http.StatusOK || got.Ticket.State != stateLeft || got.Ticket.EndedAt == nil || got.Version != version+1 {
				t.Fatalf("leave: status %d body %s", res.status, res.body)
			}
			ev := e.onlyLeftEvent(q.ID)
			before, _ := ev.payload["before"].(map[string]any)
			if ev.version != version+1 || ev.actorType != "joiner" || ev.ticketID != e.ticketID(mine.Token) || before["state"] != from {
				t.Errorf("event = %+v", ev)
			}

			again := e.leaveMine(u, mine.Ticket.Ref)
			if again.status != http.StatusOK || e.leftEvents(q.ID) != 1 || e.queueVersion(q.ID) != version+1 {
				t.Errorf("second leave: status %d, %d events, version %d", again.status, e.leftEvents(q.ID), e.queueVersion(q.ID))
			}
		})
	}
}

func TestLeaveMineRefusals(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u, other := e.user("Rahim Mia"), e.user("Karim Uddin")
	served := e.joinedAs(u, q.Slug)
	e.setTicket(served.Token, "served")
	theirs := e.joinedAs(other, q.Slug)
	guest := e.joined(q.Slug, "Guest")
	version := e.queueVersion(q.ID)

	res := e.leaveMine(u, served.Ticket.Ref)
	if p := res.problem(t); res.status != http.StatusConflict || p.Code != "invalid_transition" || p.CurrentState != "served" {
		t.Errorf("served: status %d body %s", res.status, res.body)
	}
	for name, ref := range map[string]string{"other user's": theirs.Ticket.Ref, "guest's": guest.Ticket.Ref, "malformed": "x"} {
		if res := e.leaveMine(u, ref); res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("%s: status %d body %s", name, res.status, res.body)
		}
	}
	if res := e.doAs(caller{}, http.MethodPost, "/me/tickets/"+theirs.Ticket.Ref+"/leave", "", nil); res.status != http.StatusUnauthorized {
		t.Errorf("no user: status %d", res.status)
	}
	if v := e.queueVersion(q.ID); v != version || e.leftEvents(q.ID) != 0 {
		t.Errorf("version %d events %d after refusals", v, e.leftEvents(q.ID))
	}
	if e.view(theirs.Token).Ticket.State != stateWaiting || e.view(guest.Token).Ticket.State != stateWaiting {
		t.Error("a refused leave changed someone else's ticket")
	}

	ctx := context.Background()
	db := repo.New(e.pool)
	if _, err := db.CancelActiveTickets(ctx, q.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SoftDeleteQueue(ctx, q.ID); err != nil {
		t.Fatal(err)
	}
	if res := e.leaveMine(other, theirs.Ticket.Ref); res.status != http.StatusGone || res.problem(t).Code != "queue_deleted" {
		t.Errorf("deleted queue: status %d body %s", res.status, res.body)
	}
}

func TestLeaveMineQueueBusy(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u := e.user("Rahim Mia")
	mine := e.joinedAs(u, q.Slug)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
		t.Fatal(err)
	}
	res := e.leaveMine(u, mine.Ticket.Ref)
	if res.status != http.StatusServiceUnavailable || res.problem(t).Code != "queue_busy" || res.header.Get("Retry-After") != "1" {
		t.Errorf("status %d Retry-After %q body %s", res.status, res.header.Get("Retry-After"), res.body)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
