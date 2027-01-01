package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
)

func (s *streamEnv) patchJoinAccess(queueID int64, value string) result {
	s.t.Helper()
	return s.doAs(caller{user: s.host}, http.MethodPatch, fmt.Sprintf("/queues/%d", queueID), uuid.NewString(), map[string]any{"join_access": value})
}

func (s *streamEnv) setJoinAccess(queueID int64, value string) {
	s.t.Helper()
	if res := s.patchJoinAccess(queueID, value); res.status != http.StatusOK {
		s.t.Fatalf("patch status = %d, body %s", res.status, res.body)
	}
}

func (s *streamEnv) signedInQueue() repo.Queue {
	s.t.Helper()
	row := s.hostedQueue()
	s.setJoinAccess(row.ID, "signed_in")
	return row
}

func wantProblem(t *testing.T, label string, res result, status int, code string) {
	t.Helper()
	if res.status != status || res.problem(t).Code != code {
		t.Fatalf("%s: status %d body %s, want %d %s", label, res.status, res.body, status, code)
	}
}

func rawObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return v
}

func rawView(t *testing.T, e sse) map[string]any {
	t.Helper()
	view, ok := rawObject(t, []byte(e.data))["view"].(map[string]any)
	if !ok {
		t.Fatalf("no view in %s", e.data)
	}
	return view
}

func TestJoinAccessReachesEveryView(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	guest := s.joined(row.Slug, "Guest")
	user := s.user("Member")
	joined := s.joinAs(user, row.Slug, uuid.NewString(), map[string]any{})
	if joined.status != http.StatusCreated {
		t.Fatalf("join status = %d, body %s", joined.status, joined.body)
	}
	check := func(label string, queue any, want string) {
		t.Helper()
		if got := queue.(map[string]any)["join_access"]; got != want {
			t.Errorf("%s: join_access = %v, want %q", label, got, want)
		}
	}
	check("join answer", rawObject(t, joined.body)["queue"], "anyone")

	public, ticket, dashboard := "/public/queues/"+row.Slug, "/tickets/"+guest.Token, fmt.Sprintf("/queues/%d/dashboard", row.ID)
	publicStream, ticketStream, dashboardStream := s.open(public+"/stream"), s.open(ticket+"/stream"), s.openDashboard(s.host, row.ID)
	kind := live.TypeSnapshot
	for _, want := range []string{"anyone", "signed_in", "anyone"} {
		if kind == live.TypeView {
			s.setJoinAccess(row.ID, want)
		}
		check("public", rawObject(t, s.do(http.MethodGet, public, "", nil).body), want)
		check("public stream", rawView(t, publicStream.expect(kind)), want)
		check("ticket", rawObject(t, s.do(http.MethodGet, ticket, "", nil).body)["queue"], want)
		check("ticket stream", rawView(t, ticketStream.expect(kind))["queue"], want)
		mine := rawObject(t, s.doAs(caller{user: user}, http.MethodGet, "/me/tickets", "", nil).body)["items"].([]any)
		if len(mine) != 1 {
			t.Fatalf("my tickets = %d", len(mine))
		}
		check("my tickets", mine[0].(map[string]any)["queue"], want)
		check("dashboard", rawObject(t, s.doAs(caller{user: s.host}, http.MethodGet, dashboard, "", nil).body)["queue"], want)
		check("dashboard stream", rawView(t, dashboardStream.expect(kind))["queue"], want)
		kind = live.TypeView
	}
}

func TestSignedInQueueRefusesGuests(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.signedInQueue()
	version := s.queueVersion(row.ID)
	key, body := uuid.NewString(), map[string]any{"display_name": "Rahim"}

	res := s.join(row.Slug, key, body)
	wantProblem(t, "guest", res, http.StatusForbidden, "sign_in_required")
	if loc := res.header.Get("Location"); loc != "" {
		t.Errorf("refused join sent Location %q", loc)
	}
	if v := s.queueVersion(row.ID); v != version {
		t.Errorf("version = %d after a refused join, want %d", v, version)
	}
	if n := s.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, row.ID); n != 0 {
		t.Errorf("tickets = %d, want 0", n)
	}
	if n := s.count(`SELECT count(*) FROM idempotency_record WHERE scope = $1`, fmt.Sprintf("join:%d", row.ID)); n != 0 {
		t.Errorf("stored answers = %d, want 0", n)
	}

	user := s.user("Rahim Mia")
	signedIn := s.joinAs(user, row.Slug, key, body)
	if signedIn.status != http.StatusCreated {
		t.Fatalf("same key after signing in: status %d body %s", signedIn.status, signedIn.body)
	}
	var out joinResponse
	signedIn.json(t, &out)
	if _, userID := s.storedTicket(out.Token); userID == nil || *userID != user.ID || out.Ticket.Number != 1 {
		t.Errorf("ticket %+v belongs to %v, want number 1 of %s", out.Ticket, userID, user.ID)
	}
	wantProblem(t, "expired token", s.doAs(caller{auth: "token_expired"}, http.MethodPost, "/public/queues/"+row.Slug+"/tickets", uuid.NewString(), body), http.StatusUnauthorized, "token_expired")

	s.setJoinAccess(row.ID, "anyone")
	s.joined(row.Slug, "Guest again")
}

func TestSignInRequiredIsNotABlockedReason(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.signedInQueue()
	if v := s.public(row.Slug); !v.AcceptsJoins || v.BlockedReason != nil {
		t.Errorf("open queue: accepts_joins %v blocked_reason %v", v.AcceptsJoins, v.BlockedReason)
	}
	body := map[string]any{"display_name": "Guest"}
	if _, err := s.pool.Exec(t.Context(), `UPDATE queue SET cap = 1 WHERE id = $1`, row.ID); err != nil {
		t.Fatal(err)
	}
	s.joinedAs(s.user("First"), row.Slug)
	wantProblem(t, "guest on a full queue", s.join(row.Slug, uuid.NewString(), body), http.StatusForbidden, "sign_in_required")
	wantProblem(t, "account on a full queue", s.joinAs(s.user("Second"), row.Slug, uuid.NewString(), body), http.StatusConflict, "queue_full")
	for state, want := range map[access.QueueState][2]string{
		access.QueuePaused: {"queue_paused", blockedPaused},
		access.QueueClosed: {"queue_closed", blockedClosed},
	} {
		s.setState(row.ID, state)
		wantProblem(t, string(state), s.join(row.Slug, uuid.NewString(), body), http.StatusConflict, want[0])
		if v := s.public(row.Slug); v.BlockedReason == nil || *v.BlockedReason != want[1] {
			t.Errorf("%s: blocked_reason = %v, want %s", state, v.BlockedReason, want[1])
		}
	}
}

func TestSignInRequiredCountsAgainstTheJoinLimit(t *testing.T) {
	e := newEnvWithLimits(t, testLimiter(t, nil, joinRule(ratelimiter.JoinQueue, ratelimiter.IP, 2)))
	q := e.queue(0)
	if _, err := e.pool.Exec(t.Context(), `UPDATE queue SET join_access = 'signed_in' WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	body := map[string]any{"display_name": "Guest"}
	for range 2 {
		res := e.join(q.Slug, uuid.NewString(), body)
		wantProblem(t, "guest", res, http.StatusForbidden, "sign_in_required")
		if res.header.Get("RateLimit-Policy") == "" || res.header.Get("RateLimit") == "" {
			t.Errorf("no rate limit headers on %v", res.header)
		}
	}
	wantProblem(t, "third try", e.join(q.Slug, uuid.NewString(), body), http.StatusTooManyRequests, "rate_limited")
}

func TestTicketsInLineSurviveTheSwitch(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	key, body := uuid.NewString(), map[string]any{"display_name": "Guest"}
	first := s.join(row.Slug, key, body)
	if first.status != http.StatusCreated {
		t.Fatalf("join status = %d, body %s", first.status, first.body)
	}
	var joined joinResponse
	first.json(t, &joined)
	second := s.joined(row.Slug, "Second guest")
	s.setJoinAccess(row.ID, "signed_in")

	replay := s.join(row.Slug, key, body)
	var again joinResponse
	replay.json(t, &again)
	if replay.status != http.StatusOK || again.Token != joined.Token || again.Ticket.Ref != joined.Ticket.Ref {
		t.Fatalf("replay status %d body %s, want 200 with the same ticket", replay.status, replay.body)
	}
	wantProblem(t, "new guest join", s.join(row.Slug, uuid.NewString(), body), http.StatusForbidden, "sign_in_required")

	var view joinerTicket
	s.do(http.MethodGet, "/tickets/"+second.Token, "", nil).json(t, &view)
	if view.Ticket.State != stateWaiting || minutes(view.Ticket.Position) != 2 {
		t.Errorf("second guest after the switch = %+v", view.Ticket)
	}
	if res := s.doAs(caller{user: s.host}, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", row.ID), uuid.NewString(), nil); res.status != http.StatusOK {
		t.Fatalf("call status = %d, body %s", res.status, res.body)
	}
	s.do(http.MethodGet, "/tickets/"+joined.Token, "", nil).json(t, &view)
	if view.Ticket.State != stateCalled {
		t.Errorf("first guest = %s, want called", view.Ticket.State)
	}
	if got := s.left(second.Token); got.Ticket.State != stateLeft {
		t.Errorf("second guest = %s, want left", got.Ticket.State)
	}
}

func TestSignedInQueueKeepsOneTicketPerAccount(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.signedInQueue()
	user := s.user("Rahim Mia")
	joined := s.joinedAs(user, row.Slug)
	res := s.joinAs(user, row.Slug, uuid.NewString(), map[string]any{})
	wantProblem(t, "second join", res, http.StatusConflict, "already_in_queue")
	if ref := res.problem(t).TicketRef; ref != joined.Ticket.Ref {
		t.Errorf("ticket_ref = %q, want %q", ref, joined.Ticket.Ref)
	}
}

func TestStaffSeeWhoIsSignedIn(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.signedInQueue()
	user, gone := s.user("Account"), s.user("Gone")
	s.joinedAs(user, row.Slug)
	goneTicket := s.joinedAs(gone, row.Slug)
	queuePath := fmt.Sprintf("/queues/%d", row.ID)
	host := func(method, path string, body any) []byte {
		t.Helper()
		key := ""
		if method != http.MethodGet {
			key = uuid.NewString()
		}
		res := s.doAs(caller{user: s.host}, method, queuePath+path, key, body)
		if res.status != http.StatusOK && res.status != http.StatusCreated {
			t.Fatalf("%s %s: status %d body %s", method, path, res.status, res.body)
		}
		for _, u := range []*repo.AppUser{user, gone} {
			if strings.Contains(string(res.body), u.ID.String()) || strings.Contains(string(res.body), u.Email) {
				t.Errorf("%s %s shows an account id or email: %s", method, path, res.body)
			}
		}
		return res.body
	}
	check := func(label string, tickets any, want map[string]bool) {
		t.Helper()
		list := tickets.([]any)
		if len(list) != len(want) {
			t.Fatalf("%s: %d tickets, want %d", label, len(list), len(want))
		}
		for _, item := range list {
			tk := item.(map[string]any)
			name := tk["display_name"].(string)
			if got := tk["signed_in"]; got != want[name] {
				t.Errorf("%s: signed_in of %s = %v, want %v", label, name, got, want[name])
			}
		}
	}

	walkIn := rawObject(t, host(http.MethodPost, "/tickets", map[string]any{"display_name": "Walk-in"}))["ticket"]
	check("walk-in answer", []any{walkIn}, map[string]bool{"Walk-in": false})

	want := map[string]bool{"Account": true, "Gone": true, "Walk-in": false}
	stream := s.openDashboard(s.host, row.ID)
	snapshot := stream.expect(live.TypeSnapshot)
	if strings.Contains(snapshot.data, user.ID.String()) || strings.Contains(snapshot.data, user.Email) {
		t.Errorf("dashboard stream shows an account id or email: %s", snapshot.data)
	}
	check("dashboard stream", rawView(t, snapshot)["tickets"], want)
	check("dashboard", rawObject(t, host(http.MethodGet, "/dashboard", nil))["tickets"], want)
	check("list", rawObject(t, host(http.MethodGet, "/tickets", nil))["items"], want)
	one := rawObject(t, host(http.MethodGet, fmt.Sprintf("/tickets/%d", s.ticketID(goneTicket.Token)), nil))
	check("one ticket", []any{one}, map[string]bool{"Gone": true})

	s.deleteAccount(gone)
	var view joinerTicket
	s.do(http.MethodGet, "/tickets/"+goneTicket.Token, "", nil).json(t, &view)
	if view.Ticket.State != stateWaiting || minutes(view.Ticket.Position) != 2 {
		t.Errorf("ticket of a deleted account = %+v, want it still second", view.Ticket)
	}
	want["Gone"] = false
	check("list after the account is gone", rawObject(t, host(http.MethodGet, "/tickets", nil))["items"], want)

	called := rawObject(t, host(http.MethodPost, "/call-next", nil))["ticket"]
	check("call answer", []any{called}, map[string]bool{"Account": true})
	id := int64(called.(map[string]any)["id"].(float64))
	host(http.MethodPost, fmt.Sprintf("/tickets/%d/serve", id), nil)
	check("ended list", rawObject(t, host(http.MethodGet, "/tickets?status=ended", nil))["items"], map[string]bool{"Account": true})
}

func (s *streamEnv) waitForLockWaiters(want int) {
	s.t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for n := 0; n < want; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			s.t.Fatalf("lock waiters = %d, want %d", n, want)
		}
		if err := s.pool.QueryRow(s.t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&n); err != nil {
			s.t.Fatal(err)
		}
	}
}

func TestGuestJoinWaitingBehindTheSwitchIsRefused(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	tx, err := s.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, row.ID); err != nil {
		t.Fatal(err)
	}

	patched, joined := make(chan result, 1), make(chan result, 1)
	go func() { patched <- s.patchJoinAccess(row.ID, "signed_in") }()
	s.waitForLockWaiters(1)
	go func() { joined <- s.join(row.Slug, uuid.NewString(), map[string]any{"display_name": "Guest"}) }()
	s.waitForLockWaiters(2)
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	if res := <-patched; res.status != http.StatusOK {
		t.Fatalf("patch status = %d, body %s", res.status, res.body)
	}
	wantProblem(t, "guest join", <-joined, http.StatusForbidden, "sign_in_required")
	if n := s.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, row.ID); n != 0 {
		t.Errorf("tickets = %d, want 0", n)
	}
}

func TestGuestJoinsRacingTheSwitch(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	const n = 24
	results := make([]result, n)
	var patched result
	var wg sync.WaitGroup
	for i := range n {
		if i == n/2 {
			wg.Go(func() {
				patched = retryBusy(func(key string) result {
					return s.doAs(caller{user: s.host}, http.MethodPatch, fmt.Sprintf("/queues/%d", row.ID), key, map[string]any{"join_access": "signed_in"})
				})
			})
		}
		wg.Go(func() {
			results[i] = retryBusy(func(key string) result {
				return s.join(row.Slug, key, map[string]any{"display_name": fmt.Sprintf("Guest %d", i)})
			})
		})
	}
	wg.Wait()
	if patched.status != http.StatusOK {
		t.Fatalf("patch status = %d, body %s", patched.status, patched.body)
	}

	created := 0
	for _, res := range results {
		if res.status == http.StatusCreated {
			created++
			continue
		}
		wantProblem(t, "guest join", res, http.StatusForbidden, "sign_in_required")
	}
	if got := s.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, row.ID); got != created {
		t.Errorf("tickets = %d, want the %d created", got, created)
	}
	if late := s.count(`
SELECT count(*) FROM queue_event j JOIN queue_event u ON u.queue_id = j.queue_id AND u.type = 'queue_updated'
WHERE j.queue_id = $1 AND j.type = 'ticket_joined' AND j.version > u.version`, row.ID); late != 0 {
		t.Errorf("%d guests joined after the switch", late)
	}
	wantProblem(t, "join after the switch", s.join(row.Slug, uuid.NewString(), map[string]any{"display_name": "Late"}), http.StatusForbidden, "sign_in_required")
}
