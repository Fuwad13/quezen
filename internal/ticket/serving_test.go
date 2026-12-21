package ticket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

const actStartServing = "start-serving"

func (e *memberEnv) servingStartedAt(id int64) *time.Time {
	e.t.Helper()
	var at *time.Time
	if err := e.pool.QueryRow(context.Background(), `SELECT service_started_at FROM ticket WHERE id = $1`, id).Scan(&at); err != nil {
		e.t.Fatal(err)
	}
	return at
}

func (e *memberEnv) calledTicket() int64 {
	e.t.Helper()
	return e.called(e.callNext(e.staff)).Ticket.ID
}

func TestStartServing(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	calledOut := e.called(e.call(e.staff, ids[1]))
	before := e.version()
	events := e.events()

	out := e.done(e.act(e.staff, actStartServing, ids[1], nil))
	if out.Version != before+1 || e.events() != events+1 {
		t.Fatalf("version %d -> %d, events %d -> %d", before, out.Version, events, e.events())
	}
	tk := out.Ticket
	if tk.State != stateServing || tk.ServiceStartedAt == nil || tk.CalledAt == nil || !tk.CalledAt.Equal(*calledOut.Ticket.CalledAt) || num(tk.PeopleAhead) != 0 || tk.Position != nil {
		t.Fatalf("ticket = %+v", tk)
	}
	if out.Undo == nil || out.Undo.Action != "ticket_serving_started" || out.Undo.TicketID != ids[1] || out.Undo.Version != out.Version {
		t.Fatalf("undo = %+v", out.Undo)
	}
	ev := e.lastEvent()
	before2, _ := ev.Payload["before"].(map[string]any)
	if ev.Type != "ticket_serving_started" || ev.TicketID != ids[1] || ev.Version != out.Version || before2["state"] != stateCalled {
		t.Fatalf("event = %+v", ev)
	}
	if _, ok := before2["service_started_at"]; !ok {
		t.Fatalf("before lacks service_started_at: %+v", before2)
	}
	if got := e.getTicket(e.host, ids[1]); got.State != stateServing || got.ServiceStartedAt == nil {
		t.Fatalf("member view = %+v", got)
	}
}

func TestStartServingRefusals(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)
	e.setTicketState(ids[1], stateCalled)
	e.setTicketState(ids[2], stateServing)
	e.setTicketState(ids[3], stateServed)

	for _, c := range []struct {
		id    int64
		state string
	}{{ids[0], stateWaiting}, {ids[2], stateServing}, {ids[3], stateServed}} {
		p := e.wantProblem(e.act(e.staff, actStartServing, c.id, nil), http.StatusConflict, "invalid_transition")
		if p.CurrentState != c.state {
			t.Errorf("%s: current_state = %q", c.state, p.CurrentState)
		}
	}
	version := e.version()
	p := e.wantProblem(e.act(e.staff, actStartServing, ids[1], nil), http.StatusConflict, "counter_busy")
	if p.CurrentState != "" {
		t.Errorf("counter_busy carries current_state %q", p.CurrentState)
	}
	if e.version() != version {
		t.Fatal("a refused start changed the queue")
	}

	e.wantProblem(e.act(e.stranger, actStartServing, ids[1], nil), http.StatusNotFound, "not_found")
	e.wantProblem(e.act(e.staff, actStartServing, 999999, nil), http.StatusNotFound, "not_found")
	e.wantProblem(e.send(e.staff, actionPath(e.q.ID, ids[1], actStartServing), "", nil), http.StatusBadRequest, "idempotency_key_required")

	e.done(e.act(e.staff, actServe, ids[2], nil))
	key := uuid.NewString()
	first := e.done(e.send(e.staff, actionPath(e.q.ID, ids[1], actStartServing), key, nil))
	replay := e.done(e.send(e.staff, actionPath(e.q.ID, ids[1], actStartServing), key, nil))
	if replay.Version != first.Version || e.version() != first.Version {
		t.Fatalf("replay version %d, first %d, now %d", replay.Version, first.Version, e.version())
	}
	e.wantProblem(e.send(e.staff, actionPath(e.q.ID, ids[4], actServe), key, nil), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestStartServingConcurrently(t *testing.T) {
	press := func(e *memberEnv, ids ...int64) []result {
		out := make([]result, len(ids))
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i, id := range ids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				out[i] = e.send(e.staff, actionPath(e.q.ID, id, actStartServing), uuid.NewString(), nil)
			}()
		}
		close(start)
		wg.Wait()
		return out
	}
	codes := func(t *testing.T, res []result) []string {
		var out []string
		for _, r := range res {
			if r.status == http.StatusOK {
				out = append(out, "ok")
				continue
			}
			out = append(out, r.problem(t).Code)
		}
		slices.Sort(out)
		return out
	}
	t.Run("same ticket", func(t *testing.T) {
		e := newMemberEnv(t)
		e.ids(2)
		id := e.calledTicket()
		if got := codes(t, press(e, id, id)); !slices.Equal(got, []string{"invalid_transition", "ok"}) {
			t.Fatalf("results = %v", got)
		}
		if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_serving_started'`, e.q.ID); n != 1 {
			t.Fatalf("events = %d", n)
		}
	})
	t.Run("two tickets", func(t *testing.T) {
		e := newMemberEnv(t)
		e.ids(3)
		a, b := e.calledTicket(), e.calledTicket()
		if got := codes(t, press(e, a, b)); !slices.Equal(got, []string{"counter_busy", "ok"}) {
			t.Fatalf("results = %v", got)
		}
		if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1 AND state = 'serving'`, e.q.ID); n != 1 {
			t.Fatalf("serving tickets = %d", n)
		}
	})
}

func TestCommandsOnServingTickets(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)

	e.setTicketState(ids[0], stateServing)
	startedAt := e.servingStartedAt(ids[0])
	served := e.done(e.act(e.staff, actServe, ids[0], nil)).Ticket
	if served.State != stateServed || served.ServiceStartedAt == nil || !served.ServiceStartedAt.Equal(*startedAt) || served.EndedAt == nil {
		t.Fatalf("served from serving = %+v", served)
	}

	direct := e.calledTicket()
	if got := e.done(e.act(e.staff, actServe, direct, nil)).Ticket; got.State != stateServed || got.ServiceStartedAt != nil {
		t.Fatalf("served from called = %+v", got)
	}

	e.setTicketState(ids[2], stateServing)
	p := e.wantProblem(e.act(e.staff, actSkip, ids[2], nil), http.StatusConflict, "invalid_transition")
	if p.CurrentState != stateServing {
		t.Fatalf("skip current_state = %q", p.CurrentState)
	}

	moved := e.done(e.moveBack(ids[2], map[string]any{"mode": "places", "places": 1})).Ticket
	if moved.State != stateWaiting || moved.CalledAt != nil || moved.ServiceStartedAt != nil || num(moved.Position) != 2 {
		t.Fatalf("moved back = %+v", moved)
	}
	var calledAt, serviceAt *time.Time
	if err := e.pool.QueryRow(context.Background(), `SELECT called_at, service_started_at FROM ticket WHERE id = $1`, ids[2]).Scan(&calledAt, &serviceAt); err != nil {
		t.Fatal(err)
	}
	if calledAt != nil || serviceAt != nil {
		t.Fatalf("stored times after move back: %v %v", calledAt, serviceAt)
	}

	e.setTicketState(ids[3], stateServing)
	removed := e.done(e.act(e.staff, actRemove, ids[3], nil)).Ticket
	if removed.State != stateRemoved || removed.ServiceStartedAt == nil {
		t.Fatalf("removed = %+v", removed)
	}
}

func TestUndoServingPaths(t *testing.T) {
	t.Run("start serving", func(t *testing.T) {
		e := newMemberEnv(t)
		e.ids(2)
		id := e.calledTicket()
		want := e.snapshot(id)
		out := e.acted(e.staff, actStartServing, id, nil)
		undone := e.done(e.undo(e.staff, out.Version)).Ticket
		if undone.State != stateCalled || undone.ServiceStartedAt != nil || e.snapshot(id) != want {
			t.Fatalf("undone = %+v, stored %s, want %s", undone, e.snapshot(id), want)
		}
	})
	for _, c := range []struct {
		name   string
		action string
		body   any
	}{
		{"serve", actServe, nil},
		{"remove", actRemove, nil},
		{"move back", actMoveBack, map[string]any{"mode": "end"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newMemberEnv(t)
			ids := e.ids(3)
			e.setTicketState(ids[0], stateServing)
			want := e.snapshot(ids[0])
			out := e.acted(e.staff, c.action, ids[0], c.body)
			undone := e.done(e.undo(e.staff, out.Version)).Ticket
			if undone.State != stateServing || undone.ServiceStartedAt == nil || e.snapshot(ids[0]) != want {
				t.Fatalf("undone = %+v, stored %s, want %s", undone, e.snapshot(ids[0]), want)
			}
		})
	}
	t.Run("another ticket is serving", func(t *testing.T) {
		e := newMemberEnv(t)
		ids := e.ids(3)
		e.setTicketState(ids[0], stateServing)
		out := e.acted(e.staff, actServe, ids[0], nil)
		other := e.calledTicket()
		e.done(e.act(e.staff, actStartServing, other, nil))
		e.eventAt(e.version(), undoT0.Add(-time.Minute))
		if u := e.dashboard(e.staff).Undo; u != nil {
			t.Fatalf("dashboard offers an undo that would fail: %+v", u)
		}
		version := e.version()
		e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
		if e.version() != version || e.servingStartedAt(ids[0]) == nil {
			t.Fatal("a refused undo changed the queue")
		}
	})
	t.Run("start serving on a full queue", func(t *testing.T) {
		e := newMemberEnv(t)
		e.ids(2)
		e.exec(`UPDATE queue SET cap = 2 WHERE id = $1`, e.q.ID)
		id := e.calledTicket()
		out := e.acted(e.staff, actStartServing, id, nil)
		if got := e.done(e.undo(e.staff, out.Version)).Ticket; got.State != stateCalled {
			t.Fatalf("undone = %+v", got)
		}
	})
}

func TestServingTicketsAreActive(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	e.setTicketState(ids[0], stateServing)
	e.setTicketState(ids[1], stateCalled)

	d := e.dashboard(e.staff)
	if d.Counts.Serving != 1 || d.Counts.Called != 1 || d.Counts.Waiting != 2 || d.Counts.Active != 4 {
		t.Fatalf("counts = %+v", d.Counts)
	}
	if len(d.Tickets) != 4 || d.Tickets[0].ID != ids[0] || d.Tickets[1].ID != ids[1] || d.Tickets[2].ID != ids[2] {
		t.Fatalf("dashboard order = %+v", d.Tickets)
	}

	res := e.as(e.host, http.MethodGet, "/queues", "")
	var queues struct {
		Items []struct {
			ID          int64 `json:"id"`
			ActiveCount int32 `json:"active_count"`
		} `json:"items"`
	}
	res.json(t, &queues)
	if len(queues.Items) != 1 || queues.Items[0].ActiveCount != 4 {
		t.Fatalf("queue list = %s", res.body)
	}

	e.exec(`UPDATE queue SET cap = 4 WHERE id = $1`, e.q.ID)
	e.wantProblem(e.join(e.q.Slug, uuid.NewString(), map[string]any{"display_name": "Late"}), http.StatusConflict, "queue_full")
	e.exec(`UPDATE ticket SET state = 'waiting', called_at = NULL, service_started_at = NULL WHERE id = $1`, ids[0])
	e.setTicketState(ids[0], stateServed)
	if res := e.join(e.q.Slug, uuid.NewString(), map[string]any{"display_name": "Late"}); res.status != http.StatusCreated {
		t.Fatalf("join after serve: %d %s", res.status, res.body)
	}
}

func TestCloseAndDeleteCancelServingTickets(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(2)
	e.setTicketState(ids[0], stateServing)
	res := e.send(e.host, fmt.Sprintf("/queues/%d/close", e.q.ID), uuid.NewString(), map[string]any{"active_tickets": "cancel_all"})
	if res.status != http.StatusOK {
		t.Fatalf("close: %d %s", res.status, res.body)
	}
	if s := e.getTicket(e.host, ids[0]).State; s != "cancelled" {
		t.Fatalf("serving ticket after cancel_all = %s", s)
	}

	f := newMemberEnv(t)
	fids := f.ids(1)
	f.setTicketState(fids[0], stateServing)
	if res := f.as(f.host, http.MethodDelete, fmt.Sprintf("/queues/%d", f.q.ID), uuid.NewString()); res.status != http.StatusNoContent {
		t.Fatalf("delete: %d %s", res.status, res.body)
	}
	if n := f.count(`SELECT count(*) FROM ticket WHERE id = $1 AND state = 'cancelled'`, fids[0]); n != 1 {
		t.Fatal("serving ticket not cancelled by delete")
	}
}

func TestActiveListOrderAndPaging(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)
	e.setTicketState(ids[3], stateCalled)
	e.setTicketState(ids[4], stateServing)
	e.setTicketState(ids[1], stateCalled)
	e.exec(`UPDATE ticket SET called_at = called_at + interval '1 second' WHERE id = $1`, ids[1])
	e.exec(`UPDATE ticket SET called_at = now() + interval '1 minute', service_started_at = now() + interval '2 minutes' WHERE id = $1`, ids[4])
	want := []int64{ids[4], ids[3], ids[1], ids[0], ids[2]}

	var got []int64
	query := "?limit=1"
	for range 10 {
		page := e.list(e.staff, query)
		for _, item := range page.Items {
			got = append(got, item.ID)
		}
		if page.NextCursor == nil {
			break
		}
		query = "?limit=1&cursor=" + *page.NextCursor
	}
	if !slices.Equal(got, want) {
		t.Fatalf("paged order = %v, want %v", got, want)
	}
	all := e.list(e.staff, "")
	if all.Items[0].State != stateServing || all.Items[0].ServiceStartedAt == nil || num(all.Items[0].PeopleAhead) != 0 {
		t.Fatalf("first item = %+v", all.Items[0])
	}
}

func TestJoinerWhileServing(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(3)
	e.setTicket(tokens[0], stateServing)

	v := e.view(tokens[0])
	if v.Ticket.State != stateServing || v.Ticket.EWT.Status != ewtNone || v.Ticket.EWT.Minutes != nil || num(v.Ticket.PeopleAhead) != 0 || v.Ticket.Position != nil {
		t.Fatalf("joiner ticket = %+v", v.Ticket)
	}
	if !slices.Equal(v.Queue.ServingNumbers, []int32{1}) || v.Queue.ServingNumber != nil || !slices.Equal(v.Queue.FrontNumbers, []int32{2, 3}) {
		t.Fatalf("joiner queue = %+v", v.Queue)
	}
	pub := e.public(e.q.Slug)
	if !slices.Equal(pub.ServingNumbers, []int32{1}) || pub.ServingNumber != nil {
		t.Fatalf("public = %+v", pub)
	}
	for _, body := range []string{string(e.do(http.MethodGet, "/public/queues/"+e.q.Slug, "", nil).body), string(e.ticket(tokens[2]).body)} {
		if !strings.Contains(body, `"serving_numbers":[1]`) || strings.Contains(body, "Guest 1") {
			t.Fatalf("view %s", body)
		}
	}

	p := e.wantProblem(e.leave(tokens[0]), http.StatusConflict, "invalid_transition")
	if p.CurrentState != stateServing {
		t.Fatalf("leave current_state = %q", p.CurrentState)
	}
	e.wantProblem(e.patchToken(tokens[0], map[string]any{"notifications_on": false}), http.StatusConflict, "invalid_transition")
	if e.view(tokens[0]).Ticket.State != stateServing {
		t.Fatal("a refused leave changed the ticket")
	}

	empty := e.public(e.q.Slug)
	e.setTicket(tokens[0], stateServed)
	if empty = e.public(e.q.Slug); empty.ServingNumbers == nil || len(empty.ServingNumbers) != 0 {
		t.Fatalf("serving_numbers after serve = %v", empty.ServingNumbers)
	}
	if body := string(e.ticket(tokens[0]).body); !strings.Contains(body, `"serving_numbers":[]`) {
		t.Fatalf("ended ticket view %s", body)
	}
}

func TestJoinerStreamStaysOpenWhileServing(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	g := s.guests(row, 2)
	st := s.open("/tickets/" + g[0].Token + "/stream")
	joinerOf(t, st.expect(live.TypeSnapshot))
	s.command(row.ID, g[0].Token, "call", nil)
	joinerOf(t, st.expect(live.TypeView))
	s.command(row.ID, g[0].Token, actStartServing, nil)
	v := joinerOf(t, st.expect(live.TypeView))
	if v.View.Ticket.State != stateServing || !slices.Equal(v.View.Queue.ServingNumbers, []int32{1}) {
		t.Fatalf("view = %+v", v.View)
	}
	st.quiet(200 * time.Millisecond)
	late := s.open("/tickets/" + g[0].Token + "/stream")
	if snap := joinerOf(t, late.expect(live.TypeSnapshot)); snap.End != nil || snap.View.Ticket.State != stateServing {
		t.Fatalf("stream opened while serving = %+v", snap)
	}
	late.quiet(200 * time.Millisecond)

	pub := s.open("/public/queues/" + row.Slug + "/stream")
	snap := publicOf(t, pub.expect(live.TypeSnapshot))
	if !slices.Equal(snap.View.ServingNumbers, []int32{1}) || snap.View.ServingNumber != nil {
		t.Fatalf("public stream = %+v", snap.View)
	}

	s.command(row.ID, g[0].Token, actServe, nil)
	if final := joinerOf(t, st.expect(live.TypeView)); final.View.Ticket.State != stateServed {
		t.Fatalf("final = %+v", final.View.Ticket)
	}
	st.expect(live.TypeEnd)
}

func TestOneActiveTicketCountsServing(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	u := s.user("Bea")
	mine := s.joinedAs(u, row.Slug)
	s.setTicket(mine.Token, stateServing)
	if res := s.joinAs(u, row.Slug, uuid.NewString(), map[string]any{}); res.status != http.StatusConflict || res.problem(t).Code != "already_in_queue" || res.problem(t).TicketRef != mine.Ticket.Ref {
		t.Fatalf("second join: %d %s", res.status, res.body)
	}
	list := s.myTickets(u)
	if len(list) != 1 || list[0].Ticket.State != stateServing {
		t.Fatalf("my tickets = %+v", list)
	}
}

func TestServingStartedConstraint(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(1)
	_, err := e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'serving', called_at = now(), counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE id = $1`, ids[0])
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "ticket_serving_started_set" {
		t.Fatalf("err = %v", err)
	}
}
