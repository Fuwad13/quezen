package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
)

func (e *env) patchToken(token string, body any) result {
	return e.do(http.MethodPatch, "/tickets/"+token, "", body)
}

func (e *env) patchMine(c caller, ref string, body any) result {
	return e.doAs(c, http.MethodPatch, "/me/tickets/"+ref, "", body)
}

func (e *env) notificationEvents(queueID int64) int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_notifications_changed'`, queueID)
}

type notificationsRoute struct {
	name  string
	setup func(e *env, slug string) (patch func(body any) result, token string)
}

func notificationsRoutes() []notificationsRoute {
	return []notificationsRoute{
		{"token", func(e *env, slug string) (func(any) result, string) {
			token := e.joined(slug, "A").Token
			return func(body any) result { return e.patchToken(token, body) }, token
		}},
		{"me", func(e *env, slug string) (func(any) result, string) {
			u := e.user("Rahim Mia")
			mine := e.joinedAs(u, slug)
			return func(body any) result { return e.patchMine(caller{user: u}, mine.Ticket.Ref, body) }, mine.Token
		}},
	}
}

func TestNotificationsToggleWritesOnce(t *testing.T) {
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, token := rt.setup(e, q.Slug)
			version := e.queueVersion(q.ID)
			records := e.count(`SELECT count(*) FROM idempotency_record`)

			for i, on := range []bool{false, true} {
				res := patch(map[string]any{"notifications_on": on})
				var got joinerTicket
				res.json(t, &got)
				if res.status != http.StatusOK || got.Ticket.NotificationsOn != on || got.Version != version+int64(i)+1 {
					t.Fatalf("set %v: status %d body %s", on, res.status, res.body)
				}
			}
			if v := e.queueVersion(q.ID); v != version+2 || e.notificationEvents(q.ID) != 2 {
				t.Fatalf("version %d events %d", v, e.notificationEvents(q.ID))
			}
			var actor string
			var ticketID int64
			var raw []byte
			if err := e.pool.QueryRow(context.Background(), `SELECT actor_type, ticket_id, payload FROM queue_event WHERE queue_id = $1 AND type = 'ticket_notifications_changed' ORDER BY version LIMIT 1`, q.ID).Scan(&actor, &ticketID, &raw); err != nil {
				t.Fatal(err)
			}
			var payload struct {
				Number          int64 `json:"number"`
				NotificationsOn bool  `json:"notifications_on"`
				Before          struct {
					NotificationsOn bool `json:"notifications_on"`
				} `json:"before"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			if actor != "joiner" || ticketID != e.ticketID(token) || payload.Number != 1 || payload.NotificationsOn || !payload.Before.NotificationsOn {
				t.Errorf("event actor %s ticket %d payload %s", actor, ticketID, raw)
			}
			if n := e.count(`SELECT count(*) FROM idempotency_record`); n != records {
				t.Errorf("idempotency records = %d, was %d", n, records)
			}

			same := patch(map[string]any{"notifications_on": true})
			if same.status != http.StatusOK || e.queueVersion(q.ID) != version+2 || e.notificationEvents(q.ID) != 2 {
				t.Errorf("same value: status %d version %d events %d", same.status, e.queueVersion(q.ID), e.notificationEvents(q.ID))
			}
		})
	}
}

func TestNotificationsAllowedWhileCalledPausedClosed(t *testing.T) {
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, token := rt.setup(e, q.Slug)
			e.setTicket(token, stateCalled)
			for _, state := range []string{"paused", "closed"} {
				e.setState(q.ID, access.QueueState(state))
				if res := patch(map[string]any{"notifications_on": state == "paused"}); res.status != http.StatusOK {
					t.Errorf("%s: status %d body %s", state, res.status, res.body)
				}
			}
		})
	}
}

func TestNotificationsValidation(t *testing.T) {
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, _ := rt.setup(e, q.Slug)
			version := e.queueVersion(q.ID)
			cases := []struct {
				name     string
				body     any
				status   int
				code     string
				pointer  string
				fieldErr string
			}{
				{"empty", map[string]any{}, 422, "validation_failed", "", "no_fields"},
				{"null", map[string]any{"notifications_on": nil}, 422, "validation_failed", "/notifications_on", "not_allowed"},
				{"unknown", map[string]any{"notifications_on": true, "x": 1}, 422, "validation_failed", "/x", "unknown_field"},
				{"wrong type", map[string]any{"notifications_on": "yes"}, 400, "malformed_request", "", ""},
			}
			for _, c := range cases {
				res := patch(c.body)
				p := res.problem(t)
				if res.status != c.status || p.Code != c.code {
					t.Errorf("%s: status %d body %s", c.name, res.status, res.body)
					continue
				}
				if c.fieldErr != "" && (len(p.Errors) != 1 || p.Errors[0].Pointer != c.pointer || p.Errors[0].Code != c.fieldErr) {
					t.Errorf("%s: errors %+v", c.name, p.Errors)
				}
			}
			if e.queueVersion(q.ID) != version || e.notificationEvents(q.ID) != 0 {
				t.Errorf("a refused patch wrote")
			}
		})
	}
}

func TestNotificationsFinalTicketsConflict(t *testing.T) {
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, token := rt.setup(e, q.Slug)
			for _, state := range []string{"served", "no_show", "left", "removed", "cancelled"} {
				e.setTicket(token, state)
				version := e.queueVersion(q.ID)
				for _, on := range []bool{true, false} {
					res := patch(map[string]any{"notifications_on": on})
					p := res.problem(t)
					if res.status != http.StatusConflict || p.Code != "invalid_transition" || p.CurrentState != state {
						t.Errorf("%s/%v: status %d body %s", state, on, res.status, res.body)
					}
				}
				if e.queueVersion(q.ID) != version || e.notificationEvents(q.ID) != 0 {
					t.Errorf("%s: wrote", state)
				}
			}
		})
	}
}

func TestNotificationsQueueDeleted(t *testing.T) {
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, _ := rt.setup(e, q.Slug)
			ctx := context.Background()
			db := repo.New(e.pool)
			if _, err := db.CancelActiveTickets(ctx, q.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.SoftDeleteQueue(ctx, q.ID); err != nil {
				t.Fatal(err)
			}
			res := patch(map[string]any{"notifications_on": false})
			if res.status != http.StatusGone || res.problem(t).Code != "queue_deleted" {
				t.Errorf("status %d body %s", res.status, res.body)
			}
		})
	}
}

func TestNotificationsNotFound(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	body := map[string]any{"notifications_on": false}
	owner := e.user("Rahim Mia")
	other := e.user("Karim Mia")
	mine := e.joinedAs(owner, q.Slug)
	version := e.queueVersion(q.ID)

	results := map[string]result{
		"unknown token":   e.patchToken(strings.Repeat("a", tokenLen), body),
		"malformed token": e.patchToken("short", body),
		"other users ref": e.patchMine(caller{user: other}, mine.Ticket.Ref, body),
		"unknown ref":     e.patchMine(caller{user: owner}, strings.Repeat("A", refLen), body),
		"malformed ref":   e.patchMine(caller{user: owner}, "short", body),
	}
	for name, res := range results {
		if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("%s: status %d body %s", name, res.status, res.body)
		}
	}
	if e.queueVersion(q.ID) != version || e.notificationEvents(q.ID) != 0 {
		t.Error("a refused patch wrote")
	}
}

func TestNotificationsMineNeedsSignIn(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	u := e.user("Rahim Mia")
	mine := e.joinedAs(u, q.Slug)
	for _, c := range []caller{{}, {auth: "token_expired"}} {
		res := e.patchMine(c, mine.Ticket.Ref, map[string]any{"notifications_on": false})
		if res.status != http.StatusUnauthorized {
			t.Errorf("status %d body %s", res.status, res.body)
		}
	}
}

func TestNotificationsBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	for _, rt := range notificationsRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newEnv(t)
			q := e.queue(0)
			patch, _ := rt.setup(e, q.Slug)
			ctx := context.Background()
			tx, err := e.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
				t.Fatal(err)
			}
			res := patch(map[string]any{"notifications_on": false})
			if res.status != http.StatusServiceUnavailable || res.header.Get("Retry-After") != "1" || res.problem(t).Code != "queue_busy" {
				t.Errorf("status %d Retry-After %q body %s", res.status, res.header.Get("Retry-After"), res.body)
			}
		})
	}
}

func TestNotificationsTokenNeverLogged(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	e.logs.TakeAll()

	e.patchToken(token, map[string]any{"notifications_on": false})
	e.patchToken(token, map[string]any{})
	e.setTicket(token, "served")
	e.patchToken(token, map[string]any{"notifications_on": true})

	entries := e.logs.All()
	if len(entries) < 3 {
		t.Fatalf("log entries = %d", len(entries))
	}
	for _, entry := range entries {
		line := entry.Message + fmt.Sprint(entry.ContextMap())
		if strings.Contains(line, token) {
			t.Errorf("log entry holds the token: %s", line)
		}
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE payload::text LIKE '%' || $1 || '%'`, token); n != 0 {
		t.Errorf("events holding the token = %d", n)
	}
}
