package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/history"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const testUserHeader = "X-Test-User"

type memberEnv struct {
	*env
	host, manager, staff, stranger uuid.UUID
	q                              repo.Queue
	svc                            *Service
}

func newMemberEnv(t *testing.T) *memberEnv {
	t.Helper()
	return newMemberEnvWith(t, false)
}

func newMemberEnvWith(t *testing.T, webPush bool) *memberEnv {
	t.Helper()
	e := newOffCounterEnv(t, webPush)
	e.seat(e.q.ID, e.host, e.manager, e.staff)
	return e
}

func (e *env) seat(queueID int64, users ...uuid.UUID) {
	e.t.Helper()
	for _, user := range users {
		if _, err := e.pool.Exec(e.t.Context(), `INSERT INTO counter_member (queue_id, user_id, counter_id) SELECT queue_id, $2, id FROM counter WHERE queue_id = $1 AND position = 1 AND removed_at IS NULL`, queueID, user); err != nil {
			e.t.Fatal(err)
		}
	}
}

func newOffCounterEnv(t *testing.T, webPush bool) *memberEnv {
	t.Helper()
	pool := pgtest.New(t)
	logger := zap.NewNop().Sugar()
	requireUser := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, err := uuid.Parse(r.Header.Get(testUserHeader))
			if err != nil {
				_ = httpx.WriteProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), auth.Principal{User: repo.AppUser{ID: id}})))
		})
	}
	planner := notify.NewPlanner(webPush)
	svc := NewService(postgresql.NewStore(pool), testAppURL+"/", testSecret()).WithWebPush(webPush).WithPlanner(planner)
	queues := queue.NewHandler(queue.NewService(postgresql.NewStore(pool), testAppURL).WithPlanner(planner), requireUser, httpx.NewValidator(), logger)
	tickets := NewHandler(svc, logger,
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Minute),
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Hour)).
		WithAuth(fakeAuth(pool, false), fakeAuth(pool, true))
	members := NewMemberHandler(svc, requireUser, logger)
	counters := counter.NewHandler(counter.NewService(postgresql.NewStore(pool)), requireUser, logger)
	team := member.NewHandler(member.NewService(postgresql.NewStore(pool)), requireUser, httpx.NewValidator(), logger)
	past := history.NewHandler(history.NewService(postgresql.NewStore(pool)), requireUser, logger)
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		queues.Routes(r)
		tickets.Routes(r)
		members.Routes(r)
		counters.Routes(r)
		team.Routes(r)
		past.Routes(r)
	})
	e := &memberEnv{env: &env{t: t, pool: pool, router: r}, svc: svc}
	e.q = e.queue(0)
	e.host = e.member(e.q.ID, access.RoleHost)
	e.manager = e.member(e.q.ID, access.RoleManager)
	e.staff = e.member(e.q.ID, access.RoleStaff)
	e.stranger = e.user()
	return e
}

func (e *memberEnv) user() uuid.UUID {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	if _, err := repo.New(e.pool).CreateUser(context.Background(), repo.CreateUserParams{
		ID:          id,
		Email:       "u-" + id.String() + "@example.test",
		DisplayName: "Member",
	}); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *memberEnv) member(queueID int64, role access.QueueRole) uuid.UUID {
	e.t.Helper()
	id := e.user()
	if err := repo.New(e.pool).AddQueueMember(context.Background(), repo.AddQueueMemberParams{QueueID: queueID, UserID: id, Role: role}); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *memberEnv) as(user uuid.UUID, method, path, key string) result {
	e.t.Helper()
	req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(nil))
	if user != uuid.Nil {
		req.Header.Set(testUserHeader, user.String())
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *memberEnv) waiting(n int) []string {
	e.t.Helper()
	tokens := make([]string, n)
	for i := range tokens {
		tokens[i] = e.joined(e.q.Slug, fmt.Sprintf("Guest %d", i+1)).Token
	}
	return tokens
}

func (e *memberEnv) list(user uuid.UUID, query string) memberTicketPage {
	e.t.Helper()
	res := e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/tickets%s", e.q.ID, query), "")
	if res.status != http.StatusOK {
		e.t.Fatalf("list %q status = %d, body %s", query, res.status, res.body)
	}
	var page memberTicketPage
	res.json(e.t, &page)
	return page
}

func (e *memberEnv) getTicket(user uuid.UUID, id int64) memberTicket {
	e.t.Helper()
	res := e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/%d", e.q.ID, id), "")
	if res.status != http.StatusOK {
		e.t.Fatalf("get status = %d, body %s", res.status, res.body)
	}
	var out memberTicket
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) callNext(user uuid.UUID) result {
	return e.as(user, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), uuid.NewString())
}

func (e *memberEnv) call(user uuid.UUID, ticketID int64) result {
	return e.as(user, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/call", e.q.ID, ticketID), uuid.NewString())
}

func (e *memberEnv) called(res result) ticketCommandResult {
	e.t.Helper()
	if res.status != http.StatusOK {
		e.t.Fatalf("call status = %d, body %s", res.status, res.body)
	}
	var out ticketCommandResult
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) calledEvents() int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_called'`, e.q.ID)
}

func (e *memberEnv) wantProblem(res result, status int, code string) httpx.Problem {
	e.t.Helper()
	if res.status != status {
		e.t.Fatalf("status = %d, want %d, body %s", res.status, status, res.body)
	}
	p := res.problem(e.t)
	if p.Code != code {
		e.t.Fatalf("code = %q, want %q", p.Code, code)
	}
	return p
}

func retryBusy(send func(key string) result) result {
	key := uuid.NewString()
	for {
		res := send(key)
		if res.status != http.StatusServiceUnavailable {
			return res
		}
	}
}

func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(x, y)
}

func num(p *int32) int32 {
	if p == nil {
		return -1
	}
	return *p
}

func TestMemberRoutesMountBesideQueueRoutes(t *testing.T) {
	e := newMemberEnv(t)
	if res := e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d", e.q.ID), ""); res.status != http.StatusOK {
		t.Fatalf("get queue status = %d, body %s", res.status, res.body)
	}
	if res := e.as(e.host, http.MethodPost, fmt.Sprintf("/queues/%d/pause", e.q.ID), uuid.NewString()); res.status != http.StatusOK {
		t.Fatalf("pause status = %d, body %s", res.status, res.body)
	}
	if res := e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/tickets", e.q.ID), ""); res.status != http.StatusOK {
		t.Fatalf("list status = %d, body %s", res.status, res.body)
	}
	for _, path := range []string{
		fmt.Sprintf("/queues/%d/tickets", e.q.ID),
		fmt.Sprintf("/queues/%d/tickets/1", e.q.ID),
	} {
		e.wantProblem(e.as(uuid.Nil, http.MethodGet, path, ""), http.StatusUnauthorized, "unauthenticated")
	}
	e.wantProblem(e.as(uuid.Nil, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), uuid.NewString()), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.as(uuid.Nil, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/1/call", e.q.ID), uuid.NewString()), http.StatusUnauthorized, "unauthenticated")
}

func TestListActiveOrder(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(4)
	second := e.ticketID(tokens[1])
	e.called(e.call(e.staff, second))
	first := e.called(e.callNext(e.host))
	if first.Ticket.Number != 1 {
		t.Fatalf("call-next called %d, want 1", first.Ticket.Number)
	}

	page := e.list(e.staff, "")
	if page.Version != e.queueVersion(e.q.ID) || page.NextCursor != nil || len(page.Items) != 4 {
		t.Fatalf("page = %+v", page)
	}
	want := []struct {
		number          int32
		state           string
		position, ahead int32
	}{
		{2, stateCalled, -1, 0},
		{1, stateCalled, -1, 0},
		{3, stateWaiting, 1, 0},
		{4, stateWaiting, 2, 1},
	}
	for i, w := range want {
		got := page.Items[i]
		if got.Number != w.number || got.State != w.state || num(got.Position) != w.position || num(got.PeopleAhead) != w.ahead {
			t.Errorf("item %d = %+v (position %d, ahead %d), want %+v", i, got, num(got.Position), num(got.PeopleAhead), w)
		}
		if got.DisplayName != fmt.Sprintf("Guest %d", w.number) || got.Phone != nil || got.AddedByMember || !got.NotificationsOn || got.EndedAt != nil {
			t.Errorf("item %d = %+v", i, got)
		}
		if (got.State == stateCalled) != (got.CalledAt != nil) {
			t.Errorf("item %d called_at = %v", i, got.CalledAt)
		}
	}
}

func TestListPaging(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(120)
	e.called(e.callNext(e.host))
	e.called(e.callNext(e.host))

	seen := map[int64]bool{}
	var sizes []int
	cursor := ""
	position := int32(0)
	for {
		page := e.list(e.staff, "?limit=50&cursor="+url.QueryEscape(cursor))
		sizes = append(sizes, len(page.Items))
		for _, it := range page.Items {
			if seen[it.ID] {
				t.Fatalf("ticket %d listed twice", it.ID)
			}
			seen[it.ID] = true
			if it.State == stateWaiting {
				position++
				if num(it.Position) != position || num(it.PeopleAhead) != position-1 {
					t.Fatalf("ticket %d position %d ahead %d, want %d", it.Number, num(it.Position), num(it.PeopleAhead), position)
				}
			}
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
	}
	if fmt.Sprint(sizes) != "[50 50 20]" || len(seen) != 120 || position != 118 {
		t.Fatalf("pages %v, %d tickets, last position %d", sizes, len(seen), position)
	}

	for _, tk := range tokens[2:7] {
		e.left(tk)
	}
	var ended []int32
	cursor = ""
	for {
		page := e.list(e.manager, "?status=ended&limit=2&cursor="+url.QueryEscape(cursor))
		for _, it := range page.Items {
			if it.State != stateLeft || it.EndedAt == nil || it.Position != nil || it.PeopleAhead != nil {
				t.Fatalf("ended item %+v", it)
			}
			ended = append(ended, it.Number)
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
	}
	if fmt.Sprint(ended) != "[7 6 5 4 3]" {
		t.Fatalf("ended order %v, want newest first", ended)
	}
}

func TestListValidation(t *testing.T) {
	e := newMemberEnv(t)
	e.waiting(3)
	active := e.list(e.host, "?limit=1")
	e.left(e.joined(e.q.Slug, "A").Token)
	e.left(e.joined(e.q.Slug, "B").Token)
	ended := e.list(e.host, "?status=ended&limit=1")
	if active.NextCursor == nil || ended.NextCursor == nil {
		t.Fatal("want a next cursor on both lists")
	}
	for query, pointer := range map[string]string{
		"?limit=0":                     "/limit",
		"?limit=201":                   "/limit",
		"?limit=x":                     "/limit",
		"?status=x":                    "/status",
		"?cursor=!!":                   "/cursor",
		"?cursor=" + *ended.NextCursor: "/cursor",
		"?status=ended&cursor=" + *active.NextCursor:  "/cursor",
		"?cursor=" + encodeCursor("a:2:0:0:1"):        "/cursor",
		"?status=ended&cursor=" + encodeCursor("e:1"): "/cursor",
	} {
		res := e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/tickets%s", e.q.ID, query), "")
		p := e.wantProblem(res, http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != pointer {
			t.Errorf("%s: errors %+v, want %s", query, p.Errors, pointer)
		}
	}
}

func TestGetMemberTicket(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(3)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1]), e.ticketID(tokens[2])}

	third := e.getTicket(e.staff, ids[2])
	if third.ID != ids[2] || third.Number != 3 || num(third.Position) != 3 || num(third.PeopleAhead) != 2 || third.CalledAt != nil {
		t.Fatalf("third = %+v", third)
	}
	e.called(e.call(e.host, ids[1]))
	second := e.getTicket(e.staff, ids[1])
	if second.State != stateCalled || second.Position != nil || num(second.PeopleAhead) != 0 || second.CalledAt == nil {
		t.Fatalf("called = %+v", second)
	}
	if got := e.getTicket(e.staff, ids[2]); num(got.Position) != 2 {
		t.Fatalf("third after a call: position %d, want 2", num(got.Position))
	}
	e.left(tokens[0])
	first := e.getTicket(e.staff, ids[0])
	if first.State != stateLeft || first.Position != nil || first.PeopleAhead != nil || first.EndedAt == nil {
		t.Fatalf("ended = %+v", first)
	}

	other := e.queue(0)
	e.addTo(other.ID, e.host, access.RoleHost)
	otherToken := e.joined(other.Slug, "Elsewhere").Token
	e.wantProblem(e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/%d", e.q.ID, e.ticketID(otherToken)), ""), http.StatusNotFound, "not_found")
	for _, id := range []string{"0", "x", "999999"} {
		e.wantProblem(e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/%s", e.q.ID, id), ""), http.StatusNotFound, "not_found")
	}
}

func (e *memberEnv) addTo(queueID int64, user uuid.UUID, role access.QueueRole) {
	e.t.Helper()
	if err := repo.New(e.pool).AddQueueMember(context.Background(), repo.AddQueueMemberParams{QueueID: queueID, UserID: user, Role: role}); err != nil {
		e.t.Fatal(err)
	}
}

func TestCallNext(t *testing.T) {
	e := newMemberEnv(t)
	e.wantProblem(e.callNext(e.staff), http.StatusConflict, "nobody_waiting")
	tokens := e.waiting(2)
	firstID := e.ticketID(tokens[0])
	var orderKey int64
	if err := e.pool.QueryRow(context.Background(), `SELECT order_key FROM ticket WHERE id = $1`, firstID).Scan(&orderKey); err != nil {
		t.Fatal(err)
	}
	before := e.queueVersion(e.q.ID)

	got := e.called(e.callNext(e.staff))
	if got.Version != before+1 || e.queueVersion(e.q.ID) != before+1 {
		t.Fatalf("version %d, queue %d, want %d", got.Version, e.queueVersion(e.q.ID), before+1)
	}
	tk := got.Ticket
	if tk.ID != firstID || tk.Number != 1 || tk.State != stateCalled || tk.Position != nil || num(tk.PeopleAhead) != 0 ||
		tk.CalledAt == nil || time.Since(*tk.CalledAt) > time.Minute {
		t.Fatalf("ticket = %+v", tk)
	}

	var (
		version              int64
		actorType            string
		actorUser            uuid.UUID
		ticketID             int64
		payload              []byte
		eventCount, allCount int
	)
	if err := e.pool.QueryRow(context.Background(), `
SELECT version, actor_type, actor_user_id, ticket_id, payload FROM queue_event
WHERE queue_id = $1 AND type = 'ticket_called'`, e.q.ID).Scan(&version, &actorType, &actorUser, &ticketID, &payload); err != nil {
		t.Fatal(err)
	}
	eventCount = e.calledEvents()
	allCount = e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND version > $2`, e.q.ID, before)
	if version != before+1 || actorType != "user" || actorUser != e.staff || ticketID != firstID || eventCount != 1 || allCount != 1 {
		t.Fatalf("event v%d %s %v ticket %d, %d called events, %d new events", version, actorType, actorUser, ticketID, eventCount, allCount)
	}
	var p struct {
		Number     int32 `json:"number"`
		OutOfOrder *bool `json:"out_of_order"`
		Before     struct {
			State    string     `json:"state"`
			OrderKey int64      `json:"order_key"`
			CalledAt *time.Time `json:"called_at"`
		} `json:"before"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Number != 1 || p.OutOfOrder == nil || *p.OutOfOrder || p.Before.State != stateWaiting || p.Before.OrderKey != orderKey || p.Before.CalledAt != nil {
		t.Fatalf("payload %s", payload)
	}

	e.setState(e.q.ID, access.QueuePaused)
	if got := e.called(e.callNext(e.manager)); got.Ticket.Number != 2 {
		t.Fatalf("paused: called %d", got.Ticket.Number)
	}
	e.wantProblem(e.callNext(e.host), http.StatusConflict, "nobody_waiting")
	e.setState(e.q.ID, access.QueueClosed)
	e.setTicket(tokens[1], stateWaiting)
	if got := e.called(e.callNext(e.host)); got.Ticket.Number != 2 {
		t.Fatalf("closed: called %d", got.Ticket.Number)
	}
}

func TestCallChosenTicket(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(4)
	ids := make([]int64, len(tokens))
	for i, tk := range tokens {
		ids[i] = e.ticketID(tk)
	}
	outOfOrder := func(id int64) bool {
		var v bool
		if err := e.pool.QueryRow(context.Background(), `SELECT (payload->>'out_of_order')::boolean FROM queue_event WHERE ticket_id = $1 AND type = 'ticket_called'`, id).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}

	before := e.queueVersion(e.q.ID)
	got := e.called(e.call(e.staff, ids[2]))
	if got.Version != before+1 || got.Ticket.ID != ids[2] || got.Ticket.State != stateCalled || !outOfOrder(ids[2]) {
		t.Fatalf("out of order call = %+v", got)
	}
	e.called(e.call(e.staff, ids[0]))
	if outOfOrder(ids[0]) {
		t.Fatal("calling the first waiting ticket is out of order")
	}

	p := e.wantProblem(e.call(e.staff, ids[2]), http.StatusConflict, "invalid_transition")
	if p.CurrentState != stateCalled {
		t.Errorf("current_state = %q, want called", p.CurrentState)
	}
	e.left(tokens[3])
	p = e.wantProblem(e.call(e.staff, ids[3]), http.StatusConflict, "invalid_transition")
	if p.CurrentState != stateLeft {
		t.Errorf("current_state = %q, want left", p.CurrentState)
	}

	other := e.queue(0)
	otherID := e.ticketID(e.joined(other.Slug, "Elsewhere").Token)
	e.wantProblem(e.call(e.staff, otherID), http.StatusNotFound, "not_found")
	e.wantProblem(e.call(e.staff, 999999), http.StatusNotFound, "not_found")
	e.wantProblem(e.as(e.staff, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/x/call", e.q.ID), uuid.NewString()), http.StatusNotFound, "not_found")
	if e.calledEvents() != 2 || e.queueVersion(e.q.ID) != before+3 {
		t.Fatalf("%d called events, version %d", e.calledEvents(), e.queueVersion(e.q.ID))
	}
}

func TestParallelCallNext(t *testing.T) {
	e := newMemberEnv(t)
	e.waiting(30)
	before := e.queueVersion(e.q.ID)

	results := make([]result, 40)
	var wg sync.WaitGroup
	for i := range results {
		user := e.host
		if i%2 == 1 {
			user = e.staff
		}
		wg.Go(func() {
			results[i] = retryBusy(func(key string) result {
				return e.as(user, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), key)
			})
		})
	}
	wg.Wait()

	called := map[int64]bool{}
	var conflicts int
	for _, res := range results {
		switch res.status {
		case http.StatusOK:
			var out ticketCommandResult
			res.json(t, &out)
			if called[out.Ticket.ID] {
				t.Fatalf("ticket %d called twice", out.Ticket.ID)
			}
			called[out.Ticket.ID] = true
		case http.StatusConflict:
			if res.problem(t).Code != "nobody_waiting" {
				t.Fatalf("conflict %s", res.body)
			}
			conflicts++
		default:
			t.Fatalf("status %d, body %s", res.status, res.body)
		}
	}
	if len(called) != 30 || conflicts != 10 {
		t.Fatalf("%d called, %d nobody_waiting", len(called), conflicts)
	}
	if v := e.queueVersion(e.q.ID); v != before+30 || e.calledEvents() != 30 {
		t.Fatalf("version %d (want %d), %d events", v, before+30, e.calledEvents())
	}
	if n := e.count(`SELECT count(DISTINCT version) FROM queue_event WHERE queue_id = $1 AND version > $2`, e.q.ID, before); n != 30 {
		t.Fatalf("%d distinct new versions", n)
	}
}

func TestLeaveAgainstCall(t *testing.T) {
	e := newMemberEnv(t)
	for range 8 {
		token := e.joined(e.q.Slug, "Racer").Token
		id := e.ticketID(token)
		before := e.queueVersion(e.q.ID)
		var call, leave result
		var wg sync.WaitGroup
		wg.Go(func() {
			call = retryBusy(func(key string) result {
				return e.as(e.staff, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/call", e.q.ID, id), key)
			})
		})
		wg.Go(func() {
			leave = retryBusy(func(string) result { return e.leave(token) })
		})
		wg.Wait()

		if leave.status != http.StatusOK {
			t.Fatalf("leave status %d, body %s", leave.status, leave.body)
		}
		events := e.count(`SELECT count(*) FROM queue_event WHERE ticket_id = $1 AND type IN ('ticket_called', 'ticket_left')`, id)
		switch call.status {
		case http.StatusOK:
			if events != 2 || e.queueVersion(e.q.ID) != before+2 {
				t.Fatalf("call won: %d events, version %d", events, e.queueVersion(e.q.ID))
			}
		case http.StatusConflict:
			if p := call.problem(t); p.Code != "invalid_transition" || p.CurrentState != stateLeft {
				t.Fatalf("call lost with %s", call.body)
			}
			if events != 1 || e.queueVersion(e.q.ID) != before+1 {
				t.Fatalf("leave won: %d events, version %d", events, e.queueVersion(e.q.ID))
			}
		default:
			t.Fatalf("call status %d, body %s", call.status, call.body)
		}
		if got := e.getTicket(e.host, id); got.State != stateLeft {
			t.Fatalf("final state %s", got.State)
		}
	}
}

func TestEveryMemberSeesFullPhones(t *testing.T) {
	e := newMemberEnv(t)
	e.waiting(1)
	var phoneID int64
	if err := e.pool.QueryRow(context.Background(), `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, phone, token_hash, link_token_hash, order_key)
VALUES ($1, 1, 99, 'Phone', '+8801712345678', $2, $3, 1000000) RETURNING id`,
		e.q.ID, bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 32)).Scan(&phoneID); err != nil {
		t.Fatal(err)
	}
	plainID := e.ticketID(e.joined(e.q.Slug, "Plain").Token)

	check := func(label string, user uuid.UUID, wantFull bool) {
		t.Helper()
		views := map[string]memberTicket{"get": e.getTicket(user, phoneID)}
		for _, it := range e.list(user, "").Items {
			if it.ID == phoneID {
				views["list"] = it
			}
			if it.ID == plainID && it.Phone != nil {
				t.Errorf("%s: ticket without phone has %+v", label, it.Phone)
			}
		}
		for where, v := range views {
			if v.Phone == nil || v.Phone.Last3 != "678" {
				t.Fatalf("%s %s: phone %+v", label, where, v.Phone)
			}
			if gotFull := v.Phone.Full != nil; gotFull != wantFull || (gotFull && *v.Phone.Full != "+8801712345678") {
				t.Errorf("%s %s: full %v, want %v", label, where, v.Phone.Full, wantFull)
			}
		}
	}
	check("host", e.host, true)
	check("manager", e.manager, true)
	check("staff", e.staff, true)

	staff := e.called(e.call(e.staff, phoneID))
	if staff.Ticket.Phone == nil || staff.Ticket.Phone.Full == nil || *staff.Ticket.Phone.Full != "+8801712345678" {
		t.Errorf("staff call result phone %+v", staff.Ticket.Phone)
	}
	if _, err := e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'waiting', called_at = NULL WHERE id = $1`, phoneID); err != nil {
		t.Fatal(err)
	}

	if _, err := e.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.view_phone'`); err != nil {
		t.Fatal(err)
	}
	check("staff without the permission", e.staff, false)
	check("host with the permission", e.host, true)
}

func TestMemberTicketAccess(t *testing.T) {
	e := newMemberEnv(t)
	token := e.waiting(1)[0]
	id := e.ticketID(token)
	routes := func(user uuid.UUID) []result {
		return []result{
			e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/tickets", e.q.ID), ""),
			e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/%d", e.q.ID, id), ""),
			e.callNext(user),
			e.call(user, id),
		}
	}
	for _, res := range routes(e.stranger) {
		e.wantProblem(res, http.StatusNotFound, "not_found")
	}
	for _, path := range []string{"/queues/0/tickets", "/queues/x/tickets/1", "/queues/999999/tickets"} {
		e.wantProblem(e.as(e.host, http.MethodGet, path, ""), http.StatusNotFound, "not_found")
	}

	if _, err := e.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`); err != nil {
		t.Fatal(err)
	}
	for _, res := range routes(e.staff)[2:] {
		p := e.wantProblem(res, http.StatusForbidden, "forbidden")
		if p.RequiredPermission != access.TicketOperate {
			t.Errorf("required_permission = %q", p.RequiredPermission)
		}
	}
	e.list(e.staff, "")
	if e.calledEvents() != 0 {
		t.Fatal("refused calls wrote events")
	}

	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET deleted_at = now(), state = 'closed' WHERE id = $1`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	for _, res := range routes(e.host) {
		e.wantProblem(res, http.StatusNotFound, "not_found")
	}
}

func TestCallIdempotency(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(3)
	path := fmt.Sprintf("/queues/%d/call-next", e.q.ID)
	key := uuid.NewString()

	first := e.as(e.staff, http.MethodPost, path, key)
	again := e.as(e.staff, http.MethodPost, path, key)
	if first.status != http.StatusOK || again.status != http.StatusOK || !sameJSON(t, first.body, again.body) || e.calledEvents() != 1 {
		t.Fatalf("replay: %d %s / %d %s, %d events", first.status, first.body, again.status, again.body, e.calledEvents())
	}
	reused := e.as(e.staff, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/call", e.q.ID, e.ticketID(tokens[2])), key)
	e.wantProblem(reused, http.StatusUnprocessableEntity, "idempotency_key_reused")
	e.wantProblem(e.as(e.staff, http.MethodPost, path, ""), http.StatusBadRequest, "idempotency_key_required")
	e.wantProblem(e.as(e.staff, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/call", e.q.ID, e.ticketID(tokens[1])), "nope"), http.StatusBadRequest, "idempotency_key_required")
	if e.calledEvents() != 1 {
		t.Fatalf("%d events", e.calledEvents())
	}
}

func TestCallBusyQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newMemberEnv(t)
	id := e.ticketID(e.waiting(1)[0])
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	for _, res := range []result{e.callNext(e.host), e.call(e.host, id)} {
		e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
		if res.header.Get("Retry-After") != "1" {
			t.Errorf("Retry-After = %q", res.header.Get("Retry-After"))
		}
	}
}
