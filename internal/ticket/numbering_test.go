package ticket

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/google/uuid"
)

func (e *memberEnv) resetPath() string {
	return fmt.Sprintf("/queues/%d/numbering-reset", e.q.ID)
}

func (e *memberEnv) reset(user uuid.UUID) result {
	e.t.Helper()
	return e.send(user, e.resetPath(), uuid.NewString(), nil)
}

func (e *memberEnv) queueView(res result) queue.View {
	e.t.Helper()
	if res.status != http.StatusOK {
		e.t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var out queue.View
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) getQueue() queue.View {
	e.t.Helper()
	return e.queueView(e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d", e.q.ID), ""))
}

func (e *memberEnv) finished(n int) []joinResponse {
	e.t.Helper()
	out := make([]joinResponse, n)
	for i := range out {
		out[i] = e.joined(e.q.Slug, fmt.Sprintf("Guest %d", i+1))
		e.done(e.act(e.host, actRemove, e.ticketID(out[i].Token), nil))
	}
	return out
}

func TestNumberingResetStartsAgainAtOne(t *testing.T) {
	for _, c := range []struct {
		state access.QueueState
		enter string
		body  any
		leave string
	}{
		{access.QueueOpen, "", nil, ""},
		{access.QueuePaused, "pause", nil, "resume"},
		{access.QueueClosed, "close", map[string]any{"active_tickets": "keep_serving"}, "reopen"},
	} {
		t.Run(string(c.state), func(t *testing.T) {
			e := newMemberEnv(t)
			e.withCounters(2)
			e.finished(3)
			if c.enter != "" {
				e.queueAction(c.enter, c.body)
			}
			members := `SELECT count(*) FROM queue_member WHERE queue_id = $1`
			before, counters, team := e.getQueue(), e.counters(), e.count(members, e.q.ID)

			got := e.queueView(e.reset(e.host))
			want := before
			want.NextNumber, want.NumberingEpoch, want.Version = 1, 2, before.Version+1
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(e.getQueue(), want) {
				t.Fatalf("queue after reset\n%+v\nwant\n%+v", got, want)
			}
			if got.State != c.state {
				t.Fatalf("state = %s, want %s", got.State, c.state)
			}
			if !reflect.DeepEqual(e.counters(), counters) || e.count(members, e.q.ID) != team {
				t.Fatal("the reset changed counters or members")
			}
			typ, payload := e.eventPayload(got.Version)
			if want := (map[string]any{"numbering_epoch": 2.0, "last_number": 3.0}); typ != "numbering_reset" || !reflect.DeepEqual(payload, want) {
				t.Fatalf("event %s %v, want numbering_reset %v", typ, payload, want)
			}

			if c.leave != "" {
				e.queueAction(c.leave, nil)
			}
			if n := e.joined(e.q.Slug, "Ana").Ticket.Number; n != 1 {
				t.Errorf("first join after the reset = %d, want 1", n)
			}
			if n := e.added(e.staff, "Karim").Ticket.Number; n != 2 {
				t.Errorf("walk-in after the reset = %d, want 2", n)
			}
		})
	}
}

func TestNumberingResetBlockedByActiveTickets(t *testing.T) {
	for _, state := range []string{stateWaiting, stateCalled, stateServing} {
		t.Run(state, func(t *testing.T) {
			e := newMemberEnv(t)
			e.setTicketState(e.ids(1)[0], state)
			before, events := e.getQueue(), e.events()
			e.wantProblem(e.reset(e.host), http.StatusConflict, "numbering_reset_blocked")
			if after := e.getQueue(); !reflect.DeepEqual(after, before) || e.events() != events {
				t.Fatalf("a refused reset changed the queue: %+v", after)
			}
		})
	}
}

func TestNumberingResetAtOneChangesNothing(t *testing.T) {
	e := newMemberEnv(t)
	unchanged := func() {
		t.Helper()
		before, events := e.getQueue(), e.events()
		if got := e.queueView(e.reset(e.host)); !reflect.DeepEqual(got, before) || !reflect.DeepEqual(e.getQueue(), before) {
			t.Fatalf("queue = %+v, want %+v", got, before)
		}
		if e.events() != events {
			t.Fatal("a reset at 1 wrote an event")
		}
	}
	unchanged()
	e.finished(1)
	e.queueView(e.reset(e.host))
	unchanged()
}

func TestNumberingResetRetryResetsOnce(t *testing.T) {
	e := newMemberEnv(t)
	e.finished(2)
	key := uuid.NewString()
	first := e.send(e.host, e.resetPath(), key, nil)
	e.queueView(first)
	e.finished(1)
	again := e.send(e.host, e.resetPath(), key, nil)
	if again.status != http.StatusOK || !sameJSON(t, first.body, again.body) {
		t.Fatalf("replay %d %s, want %s", again.status, again.body, first.body)
	}
	if q := e.getQueue(); q.NumberingEpoch != 2 || q.NextNumber != 2 {
		t.Fatalf("numbering after a retry = %d/%d, want 2/2", q.NumberingEpoch, q.NextNumber)
	}
	e.wantProblem(e.send(e.host, fmt.Sprintf("/queues/%d/pause", e.q.ID), key, nil), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestNumberingResetAccess(t *testing.T) {
	e := newMemberEnv(t)
	e.finished(1)
	version := e.version()
	if p := e.wantProblem(e.reset(e.staff), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.QueueUpdate {
		t.Errorf("required_permission = %q", p.RequiredPermission)
	}
	e.wantProblem(e.reset(e.stranger), http.StatusNotFound, "not_found")
	e.wantProblem(e.reset(uuid.Nil), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.send(e.host, e.resetPath(), "", nil), http.StatusBadRequest, "idempotency_key_required")
	if e.version() != version {
		t.Fatal("a refused reset changed the queue")
	}
	if got := e.queueView(e.reset(e.manager)); got.NextNumber != 1 || got.MyAccess.Role != access.RoleManager {
		t.Fatalf("manager reset = %+v", got)
	}
}

func TestNumberingResetBusyQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newMemberEnv(t)
	e.finished(1)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	res := e.reset(e.host)
	e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
	if res.header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After %q", res.header.Get("Retry-After"))
	}
}

func TestUndoRefusedAfterNumberingReset(t *testing.T) {
	for _, c := range []struct{ action, from string }{
		{actServe, stateCalled},
		{actSkip, stateCalled},
		{actRemove, stateWaiting},
	} {
		t.Run(c.action, func(t *testing.T) {
			e := newMemberEnv(t)
			id := e.ids(1)[0]
			e.setTicketState(id, c.from)
			out := e.acted(e.staff, c.action, id, nil)
			if e.dashboard(e.staff).Undo == nil {
				t.Fatal("no undo offered before the reset")
			}
			e.queueView(e.reset(e.host))
			if undo := e.dashboard(e.staff).Undo; undo != nil {
				t.Errorf("dashboard still offers %+v after the reset", undo)
			}
			before, version := e.snapshot(id), e.version()
			e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
			if e.snapshot(id) != before || e.version() != version {
				t.Fatal("a refused undo changed the ticket or the queue")
			}
		})
	}
}

func TestUndoWorksForTicketsAfterNumberingReset(t *testing.T) {
	e := newMemberEnv(t)
	e.finished(1)
	e.queueView(e.reset(e.host))
	out := e.acted(e.staff, actRemove, e.ids(1)[0], nil)
	if got := e.done(e.undo(e.staff, out.Version)).Ticket; got.State != stateWaiting || got.Number != 1 {
		t.Fatalf("restored %+v", got)
	}
}

func TestNumberingResetBlockedAfterUndo(t *testing.T) {
	e := newMemberEnv(t)
	out := e.acted(e.staff, actRemove, e.ids(1)[0], nil)
	e.done(e.undo(e.staff, out.Version))
	e.wantProblem(e.reset(e.host), http.StatusConflict, "numbering_reset_blocked")
}

func TestNumberingResetRaces(t *testing.T) {
	e := newMemberEnv(t)
	for round := range 25 {
		removed := e.done(e.act(e.staff, actRemove, e.ids(1)[0], nil))
		names := []string{"undo", "reset", "join", "walk-in"}
		run := []func() result{
			func() result { return e.undo(e.staff, removed.Version) },
			func() result { return e.reset(e.host) },
			func() result {
				return e.join(e.q.Slug, uuid.NewString(), map[string]any{"display_name": "Ana"})
			},
			func() result {
				return e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim"})
			},
		}
		results := make([]result, len(run))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, fn := range run {
			wg.Go(func() {
				<-start
				results[i] = fn()
			})
		}
		close(start)
		wg.Wait()
		for i, res := range results {
			if res.status != http.StatusOK && res.status != http.StatusCreated && (i > 1 || res.status != http.StatusConflict) {
				t.Fatalf("round %d %s: status %d body %s", round, names[i], res.status, res.body)
			}
		}
		if n := e.count(`SELECT count(*) - count(DISTINCT number) FROM ticket WHERE queue_id = $1 AND ended_at IS NULL`, e.q.ID); n != 0 {
			t.Fatalf("round %d: %d active tickets share a number", round, n)
		}
		if n := e.count(`SELECT count(*) FROM ticket t JOIN queue q ON q.id = t.queue_id WHERE q.id = $1 AND t.ended_at IS NULL AND t.number_epoch <> q.number_epoch`, e.q.ID); n != 0 {
			t.Fatalf("round %d: %d active tickets from before the reset", round, n)
		}
		for _, id := range e.line() {
			e.done(e.act(e.host, actRemove, id, nil))
		}
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'numbering_reset'`, e.q.ID); n == 0 {
		t.Fatal("no reset ever won the race")
	}
	if e.events() != int(e.version()-e.q.Version) {
		t.Fatalf("%d events for versions %d to %d", e.events(), e.q.Version, e.version())
	}
}

func TestOldTicketsKeepTheirNumbersAfterReset(t *testing.T) {
	e := newMemberEnv(t)
	old := e.finished(2)[1]
	e.queueView(e.reset(e.host))
	e.finished(2)
	if view := e.view(old.Token); view.Ticket.Number != 2 || view.Ticket.State != stateRemoved {
		t.Fatalf("old link shows %+v", view.Ticket)
	}
	e.opens(e.linkURL(e.staff, e.ticketID(old.Token)), 2)
	var numbers []int32
	for _, row := range e.history(nil).Items {
		numbers = append(numbers, row.Number)
	}
	if !reflect.DeepEqual(numbers, []int32{2, 1, 2, 1}) {
		t.Fatalf("history numbers = %v, want 2 1 2 1", numbers)
	}
}

func TestStreamsCarryNumberingReset(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	s.leave(s.joined(row.Slug, "Ana").Token)
	pub := s.open("/public/queues/" + row.Slug + "/stream")
	dash := s.openDashboard(s.host, row.ID)
	if n := publicOf(t, pub.expect(live.TypeSnapshot)).View.NextNumber; n != 2 {
		t.Fatalf("next_number before the reset = %d, want 2", n)
	}
	dash.expect(live.TypeSnapshot)
	res := s.doAs(caller{user: s.host}, http.MethodPost, fmt.Sprintf("/queues/%d/numbering-reset", row.ID), uuid.NewString(), nil)
	if res.status != http.StatusOK {
		t.Fatalf("reset status = %d, body %s", res.status, res.body)
	}
	if n := publicOf(t, pub.expect(live.TypeView)).View.NextNumber; n != 1 {
		t.Errorf("public stream next_number = %d, want 1", n)
	}
	if q := dashboardOf(t, dash.expect(live.TypeView)).View.Queue; q.NextNumber != 1 || q.NumberingEpoch != 2 {
		t.Errorf("dashboard stream numbering = %d/%d, want 2/1", q.NumberingEpoch, q.NextNumber)
	}
	pub.quiet(100 * time.Millisecond)
}
