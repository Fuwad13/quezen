package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/google/uuid"
)

const (
	actServe    = "serve"
	actSkip     = "skip"
	actRemove   = "remove"
	actMoveBack = "move-back"
)

var allTicketStates = []string{stateWaiting, stateCalled, stateServed, stateNoShow, stateLeft, stateRemoved, "cancelled"}

func (e *memberEnv) send(user uuid.UUID, path, key string, body any) result {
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
	req := httptest.NewRequest(http.MethodPost, "/api/v1"+path, bytes.NewReader(raw))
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

func actionPath(queueID, ticketID int64, action string) string {
	return fmt.Sprintf("/queues/%d/tickets/%d/%s", queueID, ticketID, action)
}

func (e *memberEnv) act(user uuid.UUID, action string, ticketID int64, body any) result {
	e.t.Helper()
	if action == actMoveBack && body == nil {
		body = map[string]any{"mode": "places", "places": 1}
	}
	return e.send(user, actionPath(e.q.ID, ticketID, action), uuid.NewString(), body)
}

func (e *memberEnv) moveBack(ticketID int64, body any) result {
	e.t.Helper()
	return e.act(e.staff, actMoveBack, ticketID, body)
}

func (e *memberEnv) done(res result) ticketCommandResult {
	e.t.Helper()
	if res.status != http.StatusOK {
		e.t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var out ticketCommandResult
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) ids(n int) []int64 {
	e.t.Helper()
	ids := make([]int64, n)
	for i, token := range e.waiting(n) {
		ids[i] = e.ticketID(token)
	}
	return ids
}

func (e *memberEnv) setTicketState(id int64, state string) {
	e.t.Helper()
	var sql string
	switch state {
	case stateWaiting:
		sql = `UPDATE ticket SET state = $2, called_at = NULL, ended_at = NULL, counter_id = NULL WHERE id = $1`
	case stateCalled:
		sql = `UPDATE ticket SET state = $2, called_at = now(), ended_at = NULL, counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE id = $1`
	case stateServing:
		sql = `UPDATE ticket SET state = $2, called_at = now() - interval '2 minutes', service_started_at = date_trunc('second', now()) - interval '1 minute', ended_at = NULL, counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE id = $1`
	default:
		sql = `UPDATE ticket SET state = $2, ended_at = now() WHERE id = $1`
	}
	if _, err := e.pool.Exec(context.Background(), sql, id, state); err != nil {
		e.t.Fatal(err)
	}
}

func (e *memberEnv) events() int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, e.q.ID)
}

func (e *memberEnv) line() []int64 {
	e.t.Helper()
	var ids []int64
	for i, item := range e.list(e.host, "?limit=200").Items {
		if item.State != stateWaiting {
			continue
		}
		if num(item.Position) != int32(len(ids)+1) {
			e.t.Fatalf("item %d position = %d, want %d", i, num(item.Position), len(ids)+1)
		}
		ids = append(ids, item.ID)
	}
	return ids
}

type actionEvent struct {
	Type     string
	TicketID int64
	Version  int64
	Payload  map[string]any
}

func (e *memberEnv) lastEvent() actionEvent {
	e.t.Helper()
	var ev actionEvent
	var raw []byte
	if err := e.pool.QueryRow(context.Background(), `
SELECT type, ticket_id, version, payload FROM queue_event WHERE queue_id = $1 ORDER BY version DESC LIMIT 1`, e.q.ID).Scan(&ev.Type, &ev.TicketID, &ev.Version, &raw); err != nil {
		e.t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &ev.Payload); err != nil {
		e.t.Fatal(err)
	}
	return ev
}

func before(ev actionEvent) map[string]any {
	b, _ := ev.Payload["before"].(map[string]any)
	return b
}

func TestTicketActionsByState(t *testing.T) {
	e := newMemberEnv(t)
	type outcome struct {
		state, event string
	}
	want := map[string]map[string]outcome{
		actServe:    {stateCalled: {stateServed, "ticket_served"}},
		actSkip:     {stateCalled: {stateNoShow, "ticket_skipped"}},
		actRemove:   {stateWaiting: {stateRemoved, "ticket_removed"}, stateCalled: {stateRemoved, "ticket_removed"}},
		actMoveBack: {stateWaiting: {stateWaiting, "ticket_moved_back"}, stateCalled: {stateWaiting, "ticket_moved_back"}},
	}
	actions := []string{actServe, actSkip, actRemove, actMoveBack}
	ids := e.ids(len(actions)*len(allTicketStates) + 2)
	i := 0
	for _, action := range actions {
		for _, state := range allTicketStates {
			id := ids[i]
			i++
			t.Run(action+"/"+state, func(t *testing.T) {
				e.setTicketState(id, state)
				version, events := e.queueVersion(e.q.ID), e.events()
				res := e.act(e.staff, action, id, nil)
				exp, ok := want[action][state]
				if !ok {
					p := e.wantProblem(res, http.StatusConflict, "invalid_transition")
					if p.CurrentState != state {
						t.Errorf("current_state = %q, want %q", p.CurrentState, state)
					}
					if e.queueVersion(e.q.ID) != version || e.events() != events {
						t.Error("refusal wrote")
					}
					return
				}
				out := e.done(res)
				if out.Ticket.ID != id || out.Ticket.State != exp.state || out.Version != version+1 {
					t.Fatalf("result %+v, want state %s version %d", out, exp.state, version+1)
				}
				if exp.state == stateWaiting {
					if out.Ticket.CalledAt != nil || out.Ticket.EndedAt != nil || out.Ticket.Position == nil {
						t.Errorf("moved ticket %+v", out.Ticket)
					}
				} else if out.Ticket.EndedAt == nil || out.Ticket.Position != nil || out.Ticket.PeopleAhead != nil {
					t.Errorf("ended ticket %+v", out.Ticket)
				}
				if e.queueVersion(e.q.ID) != version+1 || e.events() != events+1 {
					t.Fatalf("version %d events %d", e.queueVersion(e.q.ID), e.events()-events)
				}
				ev := e.lastEvent()
				if ev.Type != exp.event || ev.TicketID != id || ev.Version != version+1 || ev.Payload["number"] != float64(out.Ticket.Number) || before(ev)["state"] != state {
					t.Errorf("event %+v", ev)
				}
			})
		}
	}
}

func TestMoveBackFromCalled(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)
	e.done(e.callNext(e.host))
	out := e.done(e.moveBack(ids[0], map[string]any{"mode": "places", "places": 2}))
	if out.Ticket.State != stateWaiting || num(out.Ticket.Position) != 3 || num(out.Ticket.PeopleAhead) != 2 || out.Ticket.CalledAt != nil {
		t.Fatalf("ticket %+v", out.Ticket)
	}
	if got, want := e.line(), []int64{ids[1], ids[2], ids[0], ids[3], ids[4]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
	ev := e.lastEvent()
	b := before(ev)
	if ev.Type != "ticket_moved_back" || b["state"] != stateCalled || b["called_at"] == nil || ev.Payload["mode"] != "places" || ev.Payload["places"] != float64(2) || ev.Payload["renumbered"] != false {
		t.Fatalf("event %+v", ev)
	}
	if e.getTicket(e.host, ids[0]).CalledAt != nil {
		t.Fatal("called_at kept")
	}
}

func TestMoveBackFromWaiting(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(5)
	out := e.done(e.moveBack(ids[0], map[string]any{"mode": "places", "places": 2}))
	if num(out.Ticket.Position) != 3 || num(out.Ticket.PeopleAhead) != 2 {
		t.Fatalf("ticket %+v", out.Ticket)
	}
	if got, want := e.line(), []int64{ids[1], ids[2], ids[0], ids[3], ids[4]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
	out = e.done(e.moveBack(ids[3], map[string]any{"mode": "places", "places": 1}))
	if num(out.Ticket.Position) != 5 {
		t.Fatalf("ticket %+v", out.Ticket)
	}
	if got, want := e.line(), []int64{ids[1], ids[2], ids[0], ids[4], ids[3]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
}

func TestMoveBackClampAndEnd(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	if out := e.done(e.moveBack(ids[0], map[string]any{"mode": "places", "places": 10})); num(out.Ticket.Position) != 4 {
		t.Fatalf("clamped ticket %+v", out.Ticket)
	}
	out := e.done(e.moveBack(ids[1], map[string]any{"mode": "end"}))
	if num(out.Ticket.Position) != 4 {
		t.Fatalf("ticket at end %+v", out.Ticket)
	}
	if ev := e.lastEvent(); ev.Payload["mode"] != "end" || ev.Payload["places"] != nil {
		t.Fatalf("event %+v", ev)
	}
	if got, want := e.line(), []int64{ids[2], ids[3], ids[0], ids[1]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
	e.done(e.callNext(e.host))
	out = e.done(e.moveBack(ids[2], map[string]any{"mode": "end"}))
	if num(out.Ticket.Position) != 4 {
		t.Fatalf("called ticket to end %+v", out.Ticket)
	}
}

func TestMoveBackAlreadyLast(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	version, events := e.queueVersion(e.q.ID), e.events()
	for _, body := range []any{map[string]any{"mode": "places", "places": 1}, map[string]any{"mode": "places", "places": 500}, map[string]any{"mode": "end"}} {
		e.wantProblem(e.moveBack(ids[2], body), http.StatusConflict, "already_last")
	}
	if e.queueVersion(e.q.ID) != version || e.events() != events {
		t.Fatal("already_last wrote")
	}
	for range ids {
		e.done(e.callNext(e.host))
	}
	out := e.done(e.moveBack(ids[1], map[string]any{"mode": "places", "places": 3}))
	if out.Ticket.State != stateWaiting || num(out.Ticket.Position) != 1 || num(out.Ticket.PeopleAhead) != 0 {
		t.Fatalf("lone called ticket %+v", out.Ticket)
	}
	e.wantProblem(e.moveBack(ids[1], map[string]any{"mode": "end"}), http.StatusConflict, "already_last")
}

func (e *memberEnv) tightenKeys() {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `UPDATE ticket SET order_key = order_key / 1024 WHERE queue_id = $1`, e.q.ID); err != nil {
		e.t.Fatal(err)
	}
}

func (e *memberEnv) waitingKeys() []int64 {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT order_key FROM ticket WHERE queue_id = $1 AND state = 'waiting' ORDER BY order_key`, e.q.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var keys []int64
	for rows.Next() {
		var k int64
		if err := rows.Scan(&k); err != nil {
			e.t.Fatal(err)
		}
		keys = append(keys, k)
	}
	return keys
}

func TestMoveBackRenumbersWhenNoGap(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(6)
	e.tightenKeys()
	e.setTicketState(ids[5], stateCalled)
	if _, err := e.pool.Exec(context.Background(), `UPDATE ticket SET order_key = 2048 WHERE id = $1`, ids[5]); err != nil {
		t.Fatal(err)
	}
	out := e.done(e.moveBack(ids[0], map[string]any{"mode": "places", "places": 2}))
	if num(out.Ticket.Position) != 3 {
		t.Fatalf("ticket %+v", out.Ticket)
	}
	if got, want := e.line(), []int64{ids[1], ids[2], ids[0], ids[3], ids[4]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
	if ev := e.lastEvent(); ev.Payload["renumbered"] != true || before(ev)["order_key"] != float64(1) {
		t.Fatalf("event %+v", ev)
	}
	keys := e.waitingKeys()
	for i, k := range []int{0, 1, 3, 4} {
		if keys[k] != int64(i+2)*1024 {
			t.Errorf("key %d = %d", k, keys[k])
		}
	}
	if keys[2] <= keys[1] || keys[2] >= keys[3] {
		t.Errorf("moved key %d not between %d and %d", keys[2], keys[1], keys[3])
	}
	if out := e.done(e.moveBack(ids[5], map[string]any{"mode": "places", "places": 1})); num(out.Ticket.Position) != 2 {
		t.Fatalf("called ticket with a taken key %+v", out.Ticket)
	}
	if got, want := e.line(), []int64{ids[1], ids[5], ids[2], ids[0], ids[3], ids[4]}; !slices.Equal(got, want) {
		t.Fatalf("line %v, want %v", got, want)
	}
}

func TestMoveBackRandomKeepsLine(t *testing.T) {
	e := newMemberEnv(t)
	waiting := e.ids(12)
	e.tightenKeys()
	var called []int64
	rng := rand.New(rand.NewPCG(5, 13))
	callNext := func() {
		if len(waiting) == 0 {
			return
		}
		e.done(e.callNext(e.host))
		called = append(called, waiting[0])
		waiting = waiting[1:]
	}
	callNext()
	callNext()
	version := e.queueVersion(e.q.ID)
	writes := int64(0)
	for step := range 150 {
		if step%20 == 19 {
			callNext()
			writes++
		}
		active := append(slices.Clone(waiting), called...)
		id := active[rng.IntN(len(active))]
		body := map[string]any{"mode": "end"}
		places := len(waiting) + len(called)
		if rng.IntN(4) > 0 {
			places = 1 + rng.IntN(6)
			body = map[string]any{"mode": "places", "places": places}
		}
		ahead := 0
		others := slices.DeleteFunc(slices.Clone(waiting), func(x int64) bool { return x == id })
		if i := slices.Index(waiting, id); i >= 0 {
			ahead = i
			if i == len(waiting)-1 {
				e.wantProblem(e.moveBack(id, body), http.StatusConflict, "already_last")
				continue
			}
		}
		target := min(ahead+places, len(others))
		out := e.done(e.moveBack(id, body))
		writes++
		waiting = slices.Insert(others, target, id)
		called = slices.DeleteFunc(called, func(x int64) bool { return x == id })
		if num(out.Ticket.Position) != int32(target+1) {
			t.Fatalf("step %d: position %d, want %d", step, num(out.Ticket.Position), target+1)
		}
		if got := e.line(); !slices.Equal(got, waiting) {
			t.Fatalf("step %d: line %v, want %v", step, got, waiting)
		}
	}
	if e.queueVersion(e.q.ID) != version+writes {
		t.Fatalf("version %d, want %d", e.queueVersion(e.q.ID), version+writes)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_moved_back' AND payload->>'renumbered' = 'true'`, e.q.ID); n == 0 {
		t.Fatal("no move back renumbered")
	}
}

func TestMoveBackValidation(t *testing.T) {
	e := newMemberEnv(t)
	id := e.ids(3)[0]
	version := e.queueVersion(e.q.ID)
	e.wantProblem(e.moveBack(id, ""), http.StatusBadRequest, "malformed_request")
	e.wantProblem(e.moveBack(id, `{"mode":"places","places":2.5}`), http.StatusBadRequest, "malformed_request")
	tests := []struct {
		body    string
		pointer string
		code    string
	}{
		{`{"mode":"end","extra":1}`, "/extra", "unknown_field"},
		{`{}`, "/mode", "required"},
		{`{"places":2}`, "/mode", "required"},
		{`{"mode":"up"}`, "/mode", "invalid_format"},
		{`{"mode":"places"}`, "/places", "required"},
		{`{"mode":"places","places":null}`, "/places", "required"},
		{`{"mode":"places","places":0}`, "/places", "out_of_range"},
		{`{"mode":"places","places":501}`, "/places", "out_of_range"},
		{`{"mode":"end","places":2}`, "/places", "not_allowed"},
	}
	for _, tt := range tests {
		p := e.wantProblem(e.moveBack(id, tt.body), http.StatusUnprocessableEntity, "validation_failed")
		want := []string{tt.pointer, tt.code}
		if len(p.Errors) != 1 || !reflect.DeepEqual([]string{p.Errors[0].Pointer, p.Errors[0].Code}, want) {
			t.Errorf("%s: errors %+v, want %v", tt.body, p.Errors, want)
		}
	}
	if e.queueVersion(e.q.ID) != version {
		t.Fatal("refused move back wrote")
	}
	e.done(e.moveBack(id, `{"mode":"places","places":500}`))
	e.done(e.moveBack(e.line()[0], `{"mode":"end","places":null}`))
}

func TestTicketActionsAccess(t *testing.T) {
	e := newMemberEnv(t)
	id := e.ids(2)[0]
	e.setTicketState(id, stateCalled)
	other := e.queue(0)
	otherID := e.ticketID(e.joined(other.Slug, "Other").Token)
	e.setTicketState(otherID, stateCalled)
	actions := []string{actServe, actSkip, actRemove, actMoveBack}
	events := e.events()

	for _, action := range actions {
		e.wantProblem(e.act(e.stranger, action, id, nil), http.StatusNotFound, "not_found")
		e.wantProblem(e.act(e.host, action, otherID, nil), http.StatusNotFound, "not_found")
		e.wantProblem(e.act(e.host, action, 999999, nil), http.StatusNotFound, "not_found")
		for _, path := range []string{
			fmt.Sprintf("/queues/0/tickets/%d/%s", id, action),
			fmt.Sprintf("/queues/x/tickets/%d/%s", id, action),
			fmt.Sprintf("/queues/%d/tickets/0/%s", e.q.ID, action),
			fmt.Sprintf("/queues/%d/tickets/x/%s", e.q.ID, action),
			fmt.Sprintf("/queues/999999/tickets/%d/%s", id, action),
		} {
			e.wantProblem(e.send(e.host, path, uuid.NewString(), `{"mode":"end"}`), http.StatusNotFound, "not_found")
		}
		e.wantProblem(e.send(uuid.Nil, actionPath(e.q.ID, id, action), uuid.NewString(), nil), http.StatusUnauthorized, "unauthenticated")
	}

	if _, err := e.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`); err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		p := e.wantProblem(e.act(e.staff, action, id, nil), http.StatusForbidden, "forbidden")
		if p.RequiredPermission != access.TicketOperate {
			t.Errorf("%s required_permission = %q", action, p.RequiredPermission)
		}
	}

	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET deleted_at = now(), state = 'closed' WHERE id = $1`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		e.wantProblem(e.act(e.host, action, id, nil), http.StatusNotFound, "not_found")
	}
	if e.events() != events {
		t.Fatal("refused actions wrote events")
	}
}

func TestTicketActionsIdempotency(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(4)
	e.setTicketState(ids[0], stateCalled)
	key := uuid.NewString()
	path := actionPath(e.q.ID, ids[0], actServe)
	first := e.send(e.staff, path, key, nil)
	again := e.send(e.staff, path, key, nil)
	if first.status != http.StatusOK || again.status != http.StatusOK || !sameJSON(t, first.body, again.body) {
		t.Fatalf("replay: %d %s / %d %s", first.status, first.body, again.status, again.body)
	}
	events := e.events()
	e.wantProblem(e.send(e.staff, actionPath(e.q.ID, ids[1], actRemove), key, nil), http.StatusUnprocessableEntity, "idempotency_key_reused")

	moveKey := uuid.NewString()
	movePath := actionPath(e.q.ID, ids[1], actMoveBack)
	e.done(e.send(e.staff, movePath, moveKey, map[string]any{"mode": "places", "places": 1}))
	e.done(e.send(e.staff, movePath, moveKey, map[string]any{"mode": "places", "places": 1}))
	e.wantProblem(e.send(e.staff, movePath, moveKey, map[string]any{"mode": "places", "places": 2}), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if e.events() != events+1 {
		t.Fatalf("%d events, want %d", e.events(), events+1)
	}

	for _, action := range []string{actServe, actSkip, actRemove, actMoveBack} {
		for _, k := range []string{"", "nope"} {
			e.wantProblem(e.send(e.staff, actionPath(e.q.ID, ids[2], action), k, `{"mode":"end"}`), http.StatusBadRequest, "idempotency_key_required")
		}
	}
}

func TestTicketActionsInEveryQueueState(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(9)
	for i, state := range []access.QueueState{access.QueuePaused, access.QueueClosed, access.QueueOpen} {
		e.setState(e.q.ID, state)
		base := ids[i*3:]
		e.setTicketState(base[0], stateCalled)
		e.setTicketState(base[1], stateCalled)
		e.setTicketState(base[2], stateCalled)
		e.done(e.act(e.staff, actServe, base[0], nil))
		e.done(e.act(e.staff, actSkip, base[1], nil))
		e.done(e.act(e.staff, actMoveBack, base[2], nil))
		e.done(e.act(e.staff, actRemove, base[2], nil))
	}
}

func TestTicketActionsBusyQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newMemberEnv(t)
	id := e.ids(2)[0]
	e.setTicketState(id, stateCalled)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{actServe, actSkip, actRemove, actMoveBack} {
		res := e.act(e.host, action, id, nil)
		e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
		if res.header.Get("Retry-After") != "1" {
			t.Errorf("%s Retry-After = %q", action, res.header.Get("Retry-After"))
		}
	}
}
