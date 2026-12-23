package ticket

import (
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/google/uuid"
)

func (e *memberEnv) leaveCounter(user uuid.UUID) result {
	e.t.Helper()
	return e.req(user, http.MethodPost, e.counterPath("/leave"), uuid.NewString(), nil)
}

func (e *memberEnv) setCounter(user uuid.UUID, id int64, action string) result {
	e.t.Helper()
	return e.req(user, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/%s", id, action)), uuid.NewString(), nil)
}

func (e *memberEnv) patchMember(user, target uuid.UUID, body any) result {
	e.t.Helper()
	return e.req(user, http.MethodPatch, fmt.Sprintf("/queues/%d/members/%s", e.q.ID, target), uuid.NewString(), body)
}

func (e *memberEnv) removeMember(user, target uuid.UUID) result {
	e.t.Helper()
	return e.req(user, http.MethodDelete, fmt.Sprintf("/queues/%d/members/%s", e.q.ID, target), uuid.NewString(), nil)
}

func (e *memberEnv) roleOf(user uuid.UUID) string {
	e.t.Helper()
	var role string
	if err := e.pool.QueryRow(e.t.Context(), `SELECT role FROM queue_member WHERE queue_id = $1 AND user_id = $2`, e.q.ID, user).Scan(&role); err != nil {
		e.t.Fatal(err)
	}
	return role
}

func (e *memberEnv) wantNotAtCounter(res result) {
	e.t.Helper()
	p := e.wantProblem(res, http.StatusConflict, "not_at_counter")
	if p.RequiredPermission != "" || p.Detail == "" {
		e.t.Fatalf("problem = %+v", p)
	}
}

func (e *memberEnv) wantCounterBusy(res result) {
	e.t.Helper()
	if p := e.wantProblem(res, http.StatusConflict, "counter_busy"); p.Detail == "" {
		e.t.Fatalf("problem = %+v", p)
	}
}

func TestCallNeedsCallerAtCounter(t *testing.T) {
	for _, counters := range []int{1, 2} {
		t.Run(fmt.Sprint(counters), func(t *testing.T) {
			e := newOffCounterEnv(t, false)
			e.withCounters(counters)
			first := e.counterID(1)
			ids := e.ids(1)
			before := e.version()
			for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
				e.wantNotAtCounter(e.callNext(user))
				e.wantNotAtCounter(e.call(user, ids[0]))
				e.wantNotAtCounter(e.callTo(user, first))
			}
			if e.version() != before || e.calledEvents() != 0 {
				t.Fatal("a refused call changed something")
			}
			if counters == 1 {
				return
			}
			for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
				e.onCounter(user, 2)
				e.wantNotAtCounter(e.callTo(user, first))
			}
			if e.calledEvents() != 0 {
				t.Fatal("a refused call called a ticket")
			}
		})
	}
}

func TestCallingATicketCalledElsewhere(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(2)
	e.onCounter(e.staff, 2)
	e.onCounter(e.host, 1)
	ids := e.ids(1)
	e.called(e.call(e.staff, ids[0]))
	if p := e.wantProblem(e.call(e.host, ids[0]), http.StatusConflict, "invalid_transition"); p.CurrentState != stateCalled {
		t.Fatalf("current_state = %s", p.CurrentState)
	}
}

func TestActOnlyAtOwnCounter(t *testing.T) {
	for _, tc := range []struct{ action, state string }{
		{actStartServing, stateCalled},
		{actServe, stateCalled},
		{actServe, stateServing},
		{actSkip, stateCalled},
		{actRemove, stateCalled},
		{actRemove, stateServing},
		{actMoveBack, stateCalled},
		{actMoveBack, stateServing},
	} {
		for _, counters := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/%s/%d", tc.action, tc.state, counters), func(t *testing.T) {
				e := newOffCounterEnv(t, false)
				e.withCounters(counters)
				worker := e.member(e.q.ID, access.RoleStaff)
				e.onCounter(worker, 1)
				id := e.ids(1)[0]
				e.called(e.callNext(worker))
				if tc.state == stateServing {
					e.done(e.act(worker, actStartServing, id, nil))
				}
				before := e.snapshot(id)
				for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
					e.wantNotAtCounter(e.act(user, tc.action, id, nil))
					if counters == 2 {
						e.onCounter(user, 2)
						e.wantNotAtCounter(e.act(user, tc.action, id, nil))
					}
				}
				if e.snapshot(id) != before {
					t.Fatal("a refused action changed the ticket")
				}
				e.done(e.act(worker, tc.action, id, nil))
			})
		}
	}
}

func TestWaitingTicketsNeedNoCounter(t *testing.T) {
	e := newOffCounterEnv(t, false)
	ids := e.ids(3)
	e.done(e.act(e.staff, actRemove, ids[0], nil))
	e.done(e.act(e.staff, actMoveBack, ids[1], map[string]any{"mode": "end"}))
}

func TestLastMemberKeepsUnfinishedTickets(t *testing.T) {
	ways := []struct {
		name string
		do   func(e *memberEnv, second int64) result
		want int
	}{
		{"leave", func(e *memberEnv, _ int64) result { return e.leaveCounter(e.staff) }, http.StatusOK},
		{"join elsewhere", func(e *memberEnv, second int64) result { return e.joinCounter(e.staff, second) }, http.StatusOK},
		{"reassign", func(e *memberEnv, second int64) result {
			return e.patchMember(e.manager, e.staff, map[string]any{"counter_id": second})
		}, http.StatusOK},
		{"unassign with role", func(e *memberEnv, _ int64) result {
			return e.patchMember(e.host, e.staff, map[string]any{"counter_id": nil, "role": "manager"})
		}, http.StatusOK},
		{"removal", func(e *memberEnv, _ int64) result { return e.removeMember(e.host, e.staff) }, http.StatusNoContent},
		{"leave queue", func(e *memberEnv, _ int64) result { return e.removeMember(e.staff, e.staff) }, http.StatusNoContent},
	}
	for _, way := range ways {
		for _, state := range []string{stateCalled, stateServing} {
			for _, fix := range []string{"second member", "finished"} {
				t.Run(way.name+"/"+state+"/"+fix, func(t *testing.T) {
					e := newOffCounterEnv(t, false)
					e.withCounters(2)
					first, second := e.onCounter(e.staff, 1), e.onCounter(e.manager, 2)
					id := e.ids(1)[0]
					e.called(e.callNext(e.staff))
					if state == stateServing {
						e.done(e.act(e.staff, actStartServing, id, nil))
					}
					before, ticket := e.version(), e.snapshot(id)
					e.wantCounterBusy(way.do(e, second))
					if e.version() != before || e.snapshot(id) != ticket || !ptrIs(e.memberCounter(e.staff), first) || e.roleOf(e.staff) != "staff" {
						t.Fatal("a refused change changed something")
					}
					if fix == "finished" {
						e.done(e.act(e.staff, actServe, id, nil))
					} else {
						e.onCounter(e.host, 1)
					}
					if res := way.do(e, second); res.status != way.want {
						t.Fatalf("status = %d, want %d, body %s", res.status, way.want, res.body)
					}
				})
			}
		}
	}
}

func TestStayingOnABusyCounterChangesNothing(t *testing.T) {
	e := newOffCounterEnv(t, false)
	first := e.onCounter(e.staff, 1)
	e.ids(1)
	e.called(e.callNext(e.staff))
	before := e.version()
	e.counterList(e.joinCounter(e.staff, first))
	if res := e.patchMember(e.host, e.staff, map[string]any{"counter_id": first}); res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	if e.version() != before {
		t.Fatal("assigning the current counter changed the version")
	}
}

func TestCloseCounterWithUnfinishedTicket(t *testing.T) {
	for _, state := range []string{stateCalled, stateServing} {
		t.Run(state, func(t *testing.T) {
			e := newOffCounterEnv(t, false)
			first := e.onCounter(e.staff, 1)
			e.onCounter(e.manager, 1)
			id := e.ids(1)[0]
			e.called(e.callNext(e.staff))
			if state == stateServing {
				e.done(e.act(e.staff, actStartServing, id, nil))
			}
			before := e.version()
			for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
				e.wantCounterBusy(e.setCounter(user, first, "close"))
			}
			if e.version() != before || e.counters()[0].State != counter.StateOpen {
				t.Fatal("a refused close changed something")
			}
			e.done(e.act(e.staff, actServe, id, nil))
			e.counterList(e.setCounter(e.staff, first, "close"))
		})
	}
}

func TestOpenAndCloseWithoutBeingOnTheCounter(t *testing.T) {
	e := newOffCounterEnv(t, false)
	first := e.counterID(1)
	for _, user := range []uuid.UUID{e.host, e.manager} {
		e.counterList(e.setCounter(user, first, "close"))
		e.counterList(e.setCounter(user, first, "open"))
	}
	if p := e.wantProblem(e.setCounter(e.staff, first, "close"), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.TicketAnyCounter {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	e.counterList(e.setCounter(e.host, first, "close"))
	if p := e.wantProblem(e.setCounter(e.staff, first, "open"), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.TicketAnyCounter {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
}

func TestUndoNeedsAnOpenCounterWithAMember(t *testing.T) {
	for _, action := range []string{actServe, actMoveBack} {
		for _, state := range []string{stateCalled, stateServing} {
			for _, tc := range []struct {
				name       string
				spoil, fix func(e *memberEnv, id int64) result
			}{
				{"empty",
					func(e *memberEnv, _ int64) result { return e.leaveCounter(e.staff) },
					func(e *memberEnv, id int64) result { return e.joinCounter(e.staff, id) }},
				{"closed",
					func(e *memberEnv, id int64) result { return e.setCounter(e.host, id, "close") },
					func(e *memberEnv, id int64) result { return e.setCounter(e.host, id, "open") }},
			} {
				t.Run(action+"/"+state+"/"+tc.name, func(t *testing.T) {
					e := newOffCounterEnv(t, false)
					first := e.onCounter(e.staff, 1)
					id := e.ids(1)[0]
					e.called(e.callNext(e.staff))
					if state == stateServing {
						e.done(e.act(e.staff, actStartServing, id, nil))
					}
					ended := e.acted(e.staff, action, id, nil)
					if e.dashboard(e.staff).Undo == nil {
						t.Fatal("undo not offered while the counter is open and staffed")
					}
					e.counterList(tc.spoil(e, first))
					before := e.snapshot(id)
					e.wantProblem(e.undo(e.staff, ended.Version), http.StatusConflict, "undo_not_allowed")
					if e.snapshot(id) != before {
						t.Fatal("a refused undo changed the ticket")
					}
					if u := e.dashboard(e.staff).Undo; u != nil {
						t.Fatalf("dashboard offers undo %+v", u)
					}
					e.counterList(tc.fix(e, first))
					if u := e.dashboard(e.staff).Undo; u == nil || u.Version != ended.Version {
						t.Fatalf("dashboard undo = %+v", u)
					}
					if got := e.done(e.undo(e.staff, ended.Version)); got.Ticket.State != state || !ptrIs(got.Ticket.CounterID, first) {
						t.Fatalf("restored = %+v", got.Ticket)
					}
				})
			}
		}
	}
}

func TestUndoToWaitingNeedsNoCounter(t *testing.T) {
	e := newOffCounterEnv(t, false)
	id := e.ids(1)[0]
	removed := e.acted(e.staff, actRemove, id, nil)
	if got := e.done(e.undo(e.staff, removed.Version)); got.Ticket.State != stateWaiting {
		t.Fatalf("restored = %+v", got.Ticket)
	}
}

func TestCallAndLeaveAtOnce(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.onCounter(e.staff, 1)
	e.ids(1)
	var call, leave result
	var wg sync.WaitGroup
	wg.Go(func() { call = e.callNext(e.staff) })
	wg.Go(func() { leave = e.leaveCounter(e.staff) })
	wg.Wait()
	if call.status == http.StatusOK {
		e.wantCounterBusy(leave)
		return
	}
	e.wantNotAtCounter(call)
	e.counterList(leave)
}
