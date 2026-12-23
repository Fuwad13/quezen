package ticket

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/google/uuid"
)

var undoT0 = time.Date(2030, 5, 1, 12, 0, 0, 0, time.UTC)

func (e *memberEnv) undoPath(version int64) string {
	return fmt.Sprintf("/queues/%d/events/%d/undo", e.q.ID, version)
}

func (e *memberEnv) undo(user uuid.UUID, version int64) result {
	e.t.Helper()
	return e.send(user, e.undoPath(version), uuid.NewString(), nil)
}

func (e *memberEnv) clock(at time.Time) {
	e.svc.now = func() time.Time { return at }
}

func (e *memberEnv) eventAt(version int64, at time.Time) {
	e.t.Helper()
	e.exec(`UPDATE queue_event SET at = $3 WHERE queue_id = $1 AND version = $2`, e.q.ID, version, at)
}

func (e *memberEnv) snapshot(id int64) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), `
SELECT state || '|' || order_key || '|' || coalesce(called_at::text, '') || '|' || coalesce(service_started_at::text, '') || '|' || coalesce(ended_at::text, '') FROM ticket WHERE id = $1`, id).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *memberEnv) undoneEvents() int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'action_undone'`, e.q.ID)
}

func (e *memberEnv) version() int64 {
	return e.queueVersion(e.q.ID)
}

func (e *memberEnv) acted(user uuid.UUID, action string, id int64, body any) ticketCommandResult {
	e.t.Helper()
	out := e.done(e.act(user, action, id, body))
	var at time.Time
	if err := e.pool.QueryRow(context.Background(), `SELECT at FROM queue_event WHERE queue_id = $1 AND version = $2`, e.q.ID, out.Version).Scan(&at); err != nil {
		e.t.Fatal(err)
	}
	if out.Undo == nil || !out.Undo.ExpiresAt.Equal(at.Add(10*time.Second)) {
		e.t.Fatalf("undo %+v, event at %v", out.Undo, at)
	}
	e.eventAt(out.Version, undoT0)
	if out.Undo != nil {
		out.Undo.ExpiresAt = undoT0.Add(10 * time.Second)
	}
	e.clock(undoT0.Add(9900 * time.Millisecond))
	return out
}

func TestUndoRestoresEachAction(t *testing.T) {
	cases := []struct {
		name   string
		state  string
		action string
		event  string
		body   any
	}{
		{"serve", stateCalled, actServe, "ticket_served", nil},
		{"skip", stateCalled, actSkip, "ticket_skipped", nil},
		{"remove waiting", stateWaiting, actRemove, "ticket_removed", nil},
		{"remove called", stateCalled, actRemove, "ticket_removed", nil},
		{"move back waiting", stateWaiting, actMoveBack, "ticket_moved_back", map[string]any{"mode": "places", "places": 2}},
		{"move back called", stateCalled, actMoveBack, "ticket_moved_back", map[string]any{"mode": "end"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newMemberEnv(t)
			ids := e.ids(4)
			target := ids[1]
			e.setTicketState(target, c.state)
			wantTicket := e.snapshot(target)
			wantKeys := e.waitingKeys()
			out := e.acted(e.staff, c.action, target, c.body)
			if out.Undo == nil || out.Undo.Version != out.Version || out.Undo.Action != c.event || out.Undo.TicketID != target || out.Undo.ExpiresAt.IsZero() {
				t.Fatalf("undo %+v", out.Undo)
			}
			res := e.undo(e.staff, out.Version)
			undone := e.done(res)
			if undone.Version != out.Version+1 || e.version() != out.Version+1 || undone.Undo != nil {
				t.Fatalf("undone %+v", undone)
			}
			if got := e.snapshot(target); got != wantTicket {
				t.Fatalf("ticket %q, want %q", got, wantTicket)
			}
			if got := e.waitingKeys(); !slices.Equal(got, wantKeys) {
				t.Fatalf("keys %v, want %v", got, wantKeys)
			}
			if e.undoneEvents() != 1 {
				t.Fatalf("%d action_undone events", e.undoneEvents())
			}
			ev := e.lastEvent()
			if ev.Type != "action_undone" || ev.TicketID != target || ev.Version != undone.Version || ev.Payload["undone_version"] != float64(out.Version) {
				t.Fatalf("event %+v", ev)
			}
			if c.state == stateWaiting {
				if got := e.line(); !slices.Equal(got, ids) {
					t.Fatalf("line %v, want %v", got, ids)
				}
			}
		})
	}
}

func TestUndoWindow(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	for _, id := range ids {
		e.setTicketState(id, stateCalled)
	}
	a := e.acted(e.staff, actServe, ids[0], nil)
	b := e.acted(e.staff, actServe, ids[1], nil)
	c := e.acted(e.staff, actServe, ids[2], nil)
	e.clock(undoT0.Add(10100 * time.Millisecond))
	events := e.events()
	e.wantProblem(e.undo(e.staff, a.Version), http.StatusConflict, "undo_expired")
	e.clock(undoT0.Add(10 * time.Second))
	e.done(e.undo(e.staff, b.Version))
	e.clock(undoT0.Add(9900 * time.Millisecond))
	e.done(e.undo(e.staff, c.Version))
	if e.events() != events+2 || e.snapshot(ids[0])[:6] != "served" {
		t.Fatal("window")
	}
}

func TestUndoNotAllowed(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(6)
	joined := e.lastEvent().Version
	e.clock(undoT0)

	called := e.called(e.call(e.staff, ids[0]))
	if called.Undo != nil {
		t.Fatalf("call has undo %+v", called.Undo)
	}
	next := e.called(e.callNext(e.staff))
	if next.Undo != nil {
		t.Fatalf("call-next has undo %+v", next.Undo)
	}
	e.eventAt(called.Version, undoT0)
	e.eventAt(next.Version, undoT0)
	e.eventAt(joined, undoT0)
	e.wantProblem(e.undo(e.staff, called.Version), http.StatusConflict, "undo_not_allowed")
	e.wantProblem(e.undo(e.staff, joined), http.StatusConflict, "undo_not_allowed")

	served := e.acted(e.staff, actServe, ids[0], nil)
	undone := e.done(e.undo(e.staff, served.Version))
	e.eventAt(undone.Version, undoT0)
	events := e.events()
	p := e.wantProblem(e.undo(e.staff, served.Version), http.StatusConflict, "undo_not_allowed")
	if p.Detail != "already undone" {
		t.Fatalf("detail %q", p.Detail)
	}
	e.wantProblem(e.undo(e.staff, undone.Version), http.StatusConflict, "undo_not_allowed")

	moved := e.acted(e.staff, actMoveBack, ids[2], map[string]any{"mode": "end"})
	e.done(e.call(e.staff, ids[2]))
	p = e.wantProblem(e.undo(e.staff, moved.Version), http.StatusConflict, "undo_not_allowed")
	if p.Detail != "the ticket changed after this event" {
		t.Fatalf("detail %q", p.Detail)
	}

	removed := e.acted(e.staff, actRemove, ids[3], nil)
	e.setTicketState(ids[3], stateWaiting)
	e.exec(`INSERT INTO queue_event (queue_id, version, type, actor_type, ticket_id) VALUES ($1, $2, 'ticket_left', 'joiner', $3)`, e.q.ID, e.version()+1, ids[3])
	e.exec(`UPDATE queue SET version = version + 1 WHERE id = $1`, e.q.ID)
	e.wantProblem(e.undo(e.staff, removed.Version), http.StatusConflict, "undo_not_allowed")
	if e.undoneEvents() != 1 || e.events() != events+4 {
		t.Fatalf("events %d, undone %d", e.events(), e.undoneEvents())
	}
}

func TestUndoRenumberedMoveBackRefused(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(6)
	e.tightenKeys()
	out := e.acted(e.staff, actMoveBack, ids[0], map[string]any{"mode": "places", "places": 2})
	if ev := e.lastEvent(); ev.Payload["renumbered"] != true {
		t.Fatalf("event %+v", ev)
	}
	line := e.line()
	e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
	if !slices.Equal(e.line(), line) {
		t.Fatal("line changed")
	}
}

func TestUndoOrderKeyTaken(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	keys := e.waitingKeys()
	out := e.acted(e.staff, actMoveBack, ids[0], map[string]any{"mode": "end"})
	e.exec(`UPDATE ticket SET order_key = $2 WHERE id = $1`, ids[2], keys[0])
	e.done(e.undo(e.staff, out.Version))
	if got, want := e.line(), []int64{ids[0], ids[2], ids[1], ids[3]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
	if k := e.waitingKeys()[0]; k != keys[0]/2 {
		t.Fatalf("key %d, want %d", k, keys[0]/2)
	}
}

func TestUndoOrderKeyTakenWithoutRoom(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	keys := e.waitingKeys()
	out := e.acted(e.staff, actMoveBack, ids[0], map[string]any{"mode": "end"})
	e.exec(`UPDATE ticket SET order_key = $2 WHERE id = $1`, ids[2], keys[0])
	e.exec(`UPDATE ticket SET order_key = $2 WHERE id = $1`, ids[1], keys[0]-1)
	before := e.waitingKeys()
	e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
	if !slices.Equal(e.waitingKeys(), before) || e.undoneEvents() != 0 {
		t.Fatal("refused undo wrote")
	}
}

func TestUndoRefusedWhenQueueFullOrPersonActive(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	out := e.acted(e.staff, actRemove, ids[0], nil)
	e.exec(`UPDATE queue SET cap = 3 WHERE id = $1`, e.q.ID)
	e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
	e.exec(`UPDATE queue SET cap = NULL WHERE id = $1`, e.q.ID)
	e.exec(`UPDATE ticket SET user_id = $2 WHERE id = $1`, ids[1], e.stranger)
	e.exec(`UPDATE ticket SET user_id = $2 WHERE id = $1`, ids[0], e.stranger)
	e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
	if e.undoneEvents() != 0 || e.snapshot(ids[0])[:7] != "removed" {
		t.Fatal("refused undo wrote")
	}
}

func TestUndoAccess(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	e.setTicketState(ids[0], stateCalled)
	out := e.acted(e.staff, actServe, ids[0], nil)
	other := e.queue(0)
	e.joined(other.Slug, "Other")
	events := e.events()

	e.wantProblem(e.undo(e.stranger, out.Version), http.StatusNotFound, "not_found")
	e.wantProblem(e.undo(e.host, 999999), http.StatusNotFound, "not_found")
	e.wantProblem(e.send(e.host, fmt.Sprintf("/queues/%d/events/%d/undo", other.ID, out.Version), uuid.NewString(), nil), http.StatusNotFound, "not_found")
	for _, path := range []string{
		fmt.Sprintf("/queues/%d/events/0/undo", e.q.ID),
		fmt.Sprintf("/queues/%d/events/x/undo", e.q.ID),
		fmt.Sprintf("/queues/0/events/%d/undo", out.Version),
	} {
		res := e.send(e.host, path, uuid.NewString(), nil)
		if res.status != http.StatusBadRequest && res.status != http.StatusNotFound {
			t.Fatalf("%s status %d", path, res.status)
		}
	}
	e.wantProblem(e.send(uuid.Nil, e.undoPath(out.Version), uuid.NewString(), nil), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.send(e.host, e.undoPath(out.Version), "", nil), http.StatusBadRequest, "idempotency_key_required")

	e.exec(`CREATE TABLE held AS SELECT * FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`)
	e.exec(`DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`)
	p := e.wantProblem(e.undo(e.staff, out.Version), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.TicketOperate {
		t.Fatalf("required_permission %q", p.RequiredPermission)
	}
	if e.events() != events {
		t.Fatal("refused undo wrote events")
	}
	e.wantProblem(e.undo(e.host, out.Version), http.StatusConflict, "undo_not_allowed")
	e.exec(`INSERT INTO role_permission SELECT * FROM held`)
	e.done(e.undo(e.staff, out.Version))
}

func TestUndoOnlyOwnActions(t *testing.T) {
	cases := []struct {
		name  string
		actor func(*memberEnv) uuid.UUID
		other func(*memberEnv) uuid.UUID
	}{
		{"host undoes staff", func(e *memberEnv) uuid.UUID { return e.staff }, func(e *memberEnv) uuid.UUID { return e.host }},
		{"manager undoes staff", func(e *memberEnv) uuid.UUID { return e.staff }, func(e *memberEnv) uuid.UUID { return e.manager }},
		{"staff undoes host", func(e *memberEnv) uuid.UUID { return e.host }, func(e *memberEnv) uuid.UUID { return e.staff }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newMemberEnv(t)
			id := e.ids(2)[0]
			e.setTicketState(id, stateCalled)
			out := e.acted(c.actor(e), actServe, id, nil)
			ticket, events, version := e.snapshot(id), e.events(), e.version()
			p := e.wantProblem(e.undo(c.other(e), out.Version), http.StatusConflict, "undo_not_allowed")
			if p.Detail != "someone else did this action" {
				t.Fatalf("detail %q", p.Detail)
			}
			if e.snapshot(id) != ticket || e.events() != events || e.version() != version {
				t.Fatal("refused undo wrote")
			}
			e.clock(undoT0.Add(time.Minute))
			e.wantProblem(e.undo(c.other(e), out.Version), http.StatusConflict, "undo_not_allowed")
			e.clock(undoT0.Add(time.Second))
			e.done(e.undo(c.actor(e), out.Version))
		})
	}
}

func TestDashboardUndoIsTheCallersOwn(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)
	want := func(user uuid.UUID, undo *undoInfo) {
		t.Helper()
		got := e.dashboard(user).Undo
		if (got == nil) != (undo == nil) || (got != nil && *got != *undo) {
			t.Fatalf("dashboard undo %+v, want %+v", got, undo)
		}
	}
	first := e.acted(e.staff, actRemove, ids[0], nil)
	want(e.staff, first.Undo)
	want(e.host, nil)
	want(e.manager, nil)

	second := e.acted(e.staff, actRemove, ids[1], nil)
	hosts := e.acted(e.host, actRemove, ids[2], nil)
	want(e.staff, second.Undo)
	want(e.host, hosts.Undo)
	want(e.manager, nil)

	e.done(e.undo(e.staff, second.Version))
	want(e.staff, first.Undo)
	want(e.host, hosts.Undo)
	e.done(e.undo(e.host, hosts.Version))
	want(e.host, nil)
	want(e.staff, first.Undo)

	moved := e.acted(e.staff, actMoveBack, ids[3], map[string]any{"mode": "end"})
	want(e.staff, moved.Undo)
	taken := e.acted(e.host, actRemove, ids[3], nil)
	want(e.staff, first.Undo)
	want(e.host, taken.Undo)
	e.wantProblem(e.undo(e.staff, moved.Version), http.StatusConflict, "undo_not_allowed")
}

func TestUndoIdempotency(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	e.setTicketState(ids[0], stateCalled)
	e.setTicketState(ids[1], stateCalled)
	a := e.acted(e.staff, actServe, ids[0], nil)
	b := e.acted(e.staff, actServe, ids[1], nil)
	key := uuid.NewString()
	first := e.send(e.staff, e.undoPath(a.Version), key, nil)
	again := e.send(e.staff, e.undoPath(a.Version), key, nil)
	if first.status != http.StatusOK || again.status != http.StatusOK || !sameJSON(t, first.body, again.body) {
		t.Fatalf("replay %d %s / %d %s", first.status, first.body, again.status, again.body)
	}
	if e.undoneEvents() != 1 {
		t.Fatalf("%d action_undone events", e.undoneEvents())
	}
	e.wantProblem(e.send(e.staff, e.undoPath(b.Version), key, nil), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestUndoBusyQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newMemberEnv(t)
	id := e.ids(2)[0]
	e.setTicketState(id, stateCalled)
	out := e.acted(e.staff, actServe, id, nil)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	res := e.undo(e.host, out.Version)
	e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
	if res.header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After %q", res.header.Get("Retry-After"))
	}
}

func TestDashboardUndo(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	e.clock(undoT0)
	if e.dashboard(e.staff).Undo != nil {
		t.Fatal("undo before any action")
	}
	e.setTicketState(ids[0], stateCalled)
	e.setTicketState(ids[1], stateCalled)
	a := e.acted(e.staff, actServe, ids[0], nil)
	b := e.acted(e.staff, actSkip, ids[1], nil)
	got := e.dashboard(e.staff).Undo
	if got == nil || *got != *b.Undo {
		t.Fatalf("dashboard undo %+v, want %+v", got, b.Undo)
	}
	e.done(e.undo(e.staff, b.Version))
	e.eventAt(e.version(), undoT0)
	got = e.dashboard(e.staff).Undo
	if got == nil || *got != *a.Undo {
		t.Fatalf("dashboard undo %+v, want %+v", got, a.Undo)
	}
	e.done(e.undo(e.staff, a.Version))
	if e.dashboard(e.staff).Undo != nil {
		t.Fatal("undo after everything undone")
	}
	c := e.acted(e.staff, actRemove, ids[2], nil)
	if got := e.dashboard(e.staff).Undo; got == nil || *got != *c.Undo {
		t.Fatalf("dashboard undo %+v, want %+v", got, c.Undo)
	}
	e.clock(undoT0.Add(10100 * time.Millisecond))
	if e.dashboard(e.staff).Undo != nil {
		t.Fatal("undo after expiry")
	}
	e.clock(undoT0.Add(time.Second))
	e.done(e.call(e.staff, ids[3]))
	if got := e.dashboard(e.staff).Undo; got == nil || *got != *c.Undo {
		t.Fatalf("a call must not hide undo of other tickets: %+v", got)
	}
	e.setTicketState(ids[3], stateCalled)
	e.done(e.act(e.staff, actServe, ids[3], nil))
	e.exec(`UPDATE queue_event SET at = $2 WHERE queue_id = $1 AND version = $3`, e.q.ID, undoT0, e.version())
	e.exec(`INSERT INTO queue_event (queue_id, version, type, actor_type, ticket_id) VALUES ($1, $2, 'ticket_left', 'joiner', $3)`, e.q.ID, e.version()+1, ids[3])
	e.exec(`UPDATE queue SET version = version + 1 WHERE id = $1`, e.q.ID)
	if got := e.dashboard(e.staff).Undo; got == nil || *got != *c.Undo {
		t.Fatalf("a changed ticket must not be offered: %+v", got)
	}
}
