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

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/google/uuid"
)

type counterList struct {
	Version  int64             `json:"version"`
	Counters []counter.Counter `json:"counters"`
}

func (e *memberEnv) req(user uuid.UUID, method, path, key string, body any) result {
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
	r := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(raw))
	if user != uuid.Nil {
		r.Header.Set(testUserHeader, user.String())
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, r)
	return result{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (e *memberEnv) counterPath(suffix string) string {
	return fmt.Sprintf("/queues/%d/counters%s", e.q.ID, suffix)
}

func (e *memberEnv) counterList(res result) counterList {
	e.t.Helper()
	if res.status != http.StatusOK {
		e.t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var out counterList
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) counters() []counter.Counter {
	e.t.Helper()
	return e.counterList(e.req(e.host, http.MethodGet, e.counterPath(""), "", nil)).Counters
}

func (e *memberEnv) counterID(position int) int64 {
	e.t.Helper()
	for _, c := range e.counters() {
		if int(c.Position) == position {
			return c.ID
		}
	}
	e.t.Fatalf("no counter at position %d", position)
	return 0
}

func (e *memberEnv) setCounterCount(n int) result {
	e.t.Helper()
	return e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"counter_count": n})
}

func (e *memberEnv) withCounters(n int) {
	e.t.Helper()
	if res := e.setCounterCount(n); res.status != http.StatusOK {
		e.t.Fatalf("counter_count %d status = %d, body %s", n, res.status, res.body)
	}
}

func (e *memberEnv) joinCounter(user uuid.UUID, id int64) result {
	e.t.Helper()
	return e.req(user, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/join", id)), uuid.NewString(), nil)
}

func (e *memberEnv) onCounter(user uuid.UUID, position int) int64 {
	e.t.Helper()
	id := e.counterID(position)
	e.counterList(e.joinCounter(user, id))
	return id
}

func (e *memberEnv) callTo(user uuid.UUID, counterID int64) result {
	return e.req(user, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), uuid.NewString(), map[string]any{"counter_id": counterID})
}

func (e *memberEnv) counterOf(ticketID int64) *int64 {
	e.t.Helper()
	var id *int64
	if err := e.pool.QueryRow(context.Background(), `SELECT counter_id FROM ticket WHERE id = $1`, ticketID).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *memberEnv) eventPayload(version int64) (string, map[string]any) {
	e.t.Helper()
	var typ string
	var raw []byte
	if err := e.pool.QueryRow(context.Background(), `SELECT type, payload FROM queue_event WHERE queue_id = $1 AND version = $2`, e.q.ID, version).Scan(&typ, &raw); err != nil {
		e.t.Fatal(err)
	}
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		e.t.Fatal(err)
	}
	return typ, p
}

func (e *memberEnv) memberCounter(user uuid.UUID) *int64 {
	e.t.Helper()
	res := e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/members", e.q.ID), "", nil)
	var list struct {
		Members []struct {
			UserID    uuid.UUID `json:"user_id"`
			CounterID *int64    `json:"counter_id"`
		} `json:"members"`
	}
	res.json(e.t, &list)
	for _, m := range list.Members {
		if m.UserID == user {
			return m.CounterID
		}
	}
	e.t.Fatalf("%s is not a member", user)
	return nil
}

func ptrIs(p *int64, want int64) bool {
	return p != nil && *p == want
}

func TestCountersList(t *testing.T) {
	e := newMemberEnv(t)
	cs := e.counterList(e.req(e.staff, http.MethodGet, e.counterPath(""), "", nil))
	if cs.Version != e.version() || len(cs.Counters) != 1 {
		t.Fatalf("list = %+v", cs)
	}
	c := cs.Counters[0]
	if c.Position != 1 || c.Name != "Counter 1" || c.State != counter.StateOpen || len(c.Members) != 0 || len(c.Called) != 0 || c.Serving != nil {
		t.Fatalf("counter = %+v", c)
	}
	e.wantProblem(e.req(e.stranger, http.MethodGet, e.counterPath(""), "", nil), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(uuid.Nil, http.MethodGet, e.counterPath(""), "", nil), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.req(e.host, http.MethodGet, "/queues/0/counters", "", nil), http.StatusNotFound, "not_found")

	ids := e.ids(3)
	e.called(e.call(e.staff, ids[0]))
	e.called(e.call(e.staff, ids[1]))
	e.done(e.act(e.staff, "start-serving", ids[1], nil))
	e.onCounter(e.staff, 1)
	c = e.counters()[0]
	if len(c.Called) != 1 || c.Called[0].ID != ids[0] || c.Serving == nil || c.Serving.ID != ids[1] || len(c.Members) != 1 || c.Members[0].UserID != e.staff {
		t.Fatalf("busy counter = %+v", c)
	}
}

func TestCounterCount(t *testing.T) {
	e := newMemberEnv(t)
	before := e.version()
	res := e.setCounterCount(3)
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var view struct {
		CounterCount int32 `json:"counter_count"`
	}
	res.json(t, &view)
	cs := e.counters()
	if view.CounterCount != 3 || len(cs) != 3 || cs[2].Name != "Counter 3" || cs[2].Position != 3 {
		t.Fatalf("count %d, counters %+v", view.CounterCount, cs)
	}
	if v := e.version(); v != before+1 {
		t.Fatalf("version %d, want %d", v, before+1)
	}
	typ, p := e.eventPayload(before + 1)
	if typ != "counters_changed" || p["from"] != float64(1) || p["to"] != float64(3) {
		t.Fatalf("event %s %v", typ, p)
	}

	res = e.req(e.manager, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"counter_count": 2, "name": "Front desk"})
	if res.status != http.StatusOK || len(e.counters()) != 2 {
		t.Fatalf("manager status = %d, body %s", res.status, res.body)
	}
	if typ, p := e.eventPayload(e.version()); typ != "queue_updated" || !strings.Contains(fmt.Sprint(p["fields"]), "counter_count") {
		t.Fatalf("event %s %v", typ, p)
	}

	p403 := e.wantProblem(e.req(e.staff, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"counter_count": 1}), http.StatusForbidden, "forbidden")
	if p403.RequiredPermission != access.QueueUpdate {
		t.Fatalf("required = %s", p403.RequiredPermission)
	}
	e.exec(`DELETE FROM role_permission WHERE role = 'manager' AND permission = 'counter.manage'`)
	p403 = e.wantProblem(e.req(e.manager, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"counter_count": 1}), http.StatusForbidden, "forbidden")
	if p403.RequiredPermission != access.CounterManage || len(e.counters()) != 2 {
		t.Fatalf("required = %s, counters %d", p403.RequiredPermission, len(e.counters()))
	}

	for body, code := range map[string]string{`{"counter_count":0}`: "out_of_range", `{"counter_count":6}`: "out_of_range", `{"counter_count":null}`: "not_allowed", `{"public_names":"all"}`: "not_allowed", `{"public_names":null}`: "not_allowed"} {
		p := e.wantProblem(e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Code != code {
			t.Errorf("%s: errors %+v, want %s", body, p.Errors, code)
		}
	}
}

func TestCounterCountLowering(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(3)
	third := e.onCounter(e.staff, 3)
	e.onCounter(e.manager, 2)
	ids := e.ids(2)
	e.called(e.callTo(e.host, third))

	before := e.version()
	e.wantProblem(e.setCounterCount(2), http.StatusConflict, "counter_busy")
	if e.version() != before || len(e.counters()) != 3 || !ptrIs(e.memberCounter(e.staff), third) {
		t.Fatal("a refused lowering changed something")
	}

	e.done(e.act(e.staff, actServe, ids[0], nil))
	e.withCounters(1)
	if cs := e.counters(); len(cs) != 1 || cs[0].Position != 1 {
		t.Fatalf("counters = %+v", cs)
	}
	if e.memberCounter(e.staff) != nil || e.memberCounter(e.manager) != nil {
		t.Fatal("members stayed on removed counters")
	}
	if d := e.dashboard(e.staff); d.MyCounterID != nil || len(d.Counters) != 1 {
		t.Fatalf("dashboard my_counter_id %v counters %d", d.MyCounterID, len(d.Counters))
	}
	e.withCounters(3)
	if id := e.counterID(3); id == third {
		t.Fatal("a removed counter came back")
	}
}

func TestCreateQueueWithCounters(t *testing.T) {
	e := newMemberEnv(t)
	res := e.req(e.host, http.MethodPost, "/queues", uuid.NewString(), map[string]any{"name": "Bank", "counter_count": 3, "public_names": "first_name"})
	if res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var view struct {
		ID           int64  `json:"id"`
		CounterCount int32  `json:"counter_count"`
		PublicNames  string `json:"public_names"`
	}
	res.json(t, &view)
	if view.CounterCount != 3 || view.PublicNames != "first_name" {
		t.Fatalf("view = %+v", view)
	}
	if n := e.count(`SELECT count(*) FROM counter WHERE queue_id = $1 AND removed_at IS NULL`, view.ID); n != 3 {
		t.Fatalf("counters = %d", n)
	}
	res = e.req(e.host, http.MethodPost, "/queues", uuid.NewString(), map[string]any{"name": "Plain"})
	res.json(t, &view)
	if view.CounterCount != 1 || view.PublicNames != "none" {
		t.Fatalf("defaults = %+v", view)
	}
	for _, body := range []string{`{"name":"Q","counter_count":0}`, `{"name":"Q","counter_count":6}`, `{"name":"Q","public_names":""}`, `{"name":"Q","public_names":"full"}`} {
		p := e.wantProblem(e.req(e.host, http.MethodPost, "/queues", uuid.NewString(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 {
			t.Errorf("%s: errors %+v", body, p.Errors)
		}
	}
}

func TestCounterRename(t *testing.T) {
	e := newMemberEnv(t)
	id := e.counterID(1)
	path := e.counterPath(fmt.Sprintf("/%d", id))
	before := e.version()
	cs := e.counterList(e.req(e.manager, http.MethodPatch, path, uuid.NewString(), map[string]any{"name": "  Window A  "}))
	if cs.Counters[0].Name != "Window A" || cs.Version != before+1 {
		t.Fatalf("list = %+v", cs)
	}
	if typ, _ := e.eventPayload(before + 1); typ != "counters_changed" {
		t.Fatalf("event %s", typ)
	}
	if cs := e.counterList(e.req(e.host, http.MethodPatch, path, uuid.NewString(), map[string]any{"name": "Window A"})); cs.Version != before+1 {
		t.Fatal("renaming to the same name changed the version")
	}
	p := e.wantProblem(e.req(e.staff, http.MethodPatch, path, uuid.NewString(), map[string]any{"name": "X"}), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.CounterManage {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	for body, code := range map[string]string{`{"name":"   "}`: "required", `{}`: "required", `{"name":"` + strings.Repeat("x", 25) + `"}`: "too_long", `{"name":"A","x":1}`: "unknown_field"} {
		p := e.wantProblem(e.req(e.host, http.MethodPatch, path, uuid.NewString(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Code != code {
			t.Errorf("%s: errors %+v, want %s", body, p.Errors, code)
		}
	}
	e.wantProblem(e.req(e.host, http.MethodPatch, path, uuid.NewString(), `{`), http.StatusBadRequest, "malformed_request")
	e.wantProblem(e.req(e.host, http.MethodPatch, path, "", map[string]any{"name": "B"}), http.StatusBadRequest, "idempotency_key_required")
	e.wantProblem(e.req(e.host, http.MethodPatch, e.counterPath("/999999"), uuid.NewString(), map[string]any{"name": "B"}), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(e.stranger, http.MethodPatch, path, uuid.NewString(), map[string]any{"name": "B"}), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(uuid.Nil, http.MethodPatch, path, uuid.NewString(), map[string]any{"name": "B"}), http.StatusUnauthorized, "unauthenticated")
	key := uuid.NewString()
	e.counterList(e.req(e.host, http.MethodPatch, path, key, map[string]any{"name": "C"}))
	e.wantProblem(e.req(e.host, http.MethodPatch, path, key, map[string]any{"name": "D"}), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestCounterJoinAndLeave(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.counterID(2)
	before := e.version()
	cs := e.counterList(e.joinCounter(e.staff, second))
	if cs.Version != before+1 || len(cs.Counters[1].Members) != 1 || cs.Counters[1].Members[0].UserID != e.staff {
		t.Fatalf("list = %+v", cs)
	}
	typ, p := e.eventPayload(before + 1)
	if typ != "counter_member_assigned" || p["user_id"] != e.staff.String() || p["from"] != nil || p["to"] != float64(second) {
		t.Fatalf("event %s %v", typ, p)
	}
	if d := e.dashboard(e.staff); !ptrIs(d.MyCounterID, second) || !ptrIs(e.memberCounter(e.staff), second) {
		t.Fatalf("my_counter_id %v", d.MyCounterID)
	}
	if cs := e.counterList(e.joinCounter(e.staff, second)); cs.Version != before+1 {
		t.Fatal("joining the same counter again changed the version")
	}
	e.counterList(e.joinCounter(e.staff, first))
	if !ptrIs(e.memberCounter(e.staff), first) || len(e.counters()[1].Members) != 0 {
		t.Fatal("joining another counter did not move the member")
	}

	ids := e.ids(1)
	e.called(e.callNext(e.staff))
	leave := func(user uuid.UUID) result {
		return e.req(user, http.MethodPost, e.counterPath("/leave"), uuid.NewString(), nil)
	}
	v := e.version()
	cs = e.counterList(leave(e.staff))
	if cs.Version != v+1 || e.memberCounter(e.staff) != nil {
		t.Fatalf("leave list = %+v", cs)
	}
	if !ptrIs(e.counterOf(ids[0]), first) || len(cs.Counters[0].Called) != 1 {
		t.Fatal("leaving a counter moved its ticket")
	}
	if cs := e.counterList(leave(e.staff)); cs.Version != v+1 {
		t.Fatal("leaving with no counter changed the version")
	}
	e.wantProblem(e.joinCounter(e.stranger, first), http.StatusNotFound, "not_found")
	e.wantProblem(e.joinCounter(e.staff, 999999), http.StatusNotFound, "not_found")
	e.wantProblem(leave(e.stranger), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(e.staff, http.MethodPost, e.counterPath("/leave"), "", nil), http.StatusBadRequest, "idempotency_key_required")
	e.wantProblem(e.req(uuid.Nil, http.MethodPost, e.counterPath("/leave"), uuid.NewString(), nil), http.StatusUnauthorized, "unauthenticated")
	e.exec(`DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`)
	if p := e.wantProblem(e.joinCounter(e.staff, first), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.TicketOperate {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
}

func TestAssignMemberToCounter(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	second := e.counterID(2)
	path := fmt.Sprintf("/queues/%d/members/%s", e.q.ID, e.staff)
	res := e.req(e.manager, http.MethodPatch, path, uuid.NewString(), map[string]any{"counter_id": second})
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var m struct {
		CounterID *int64 `json:"counter_id"`
		Role      string `json:"role"`
	}
	res.json(t, &m)
	if !ptrIs(m.CounterID, second) {
		t.Fatalf("member = %+v", m)
	}
	if typ, p := e.eventPayload(e.version()); typ != "counter_member_assigned" || p["to"] != float64(second) {
		t.Fatalf("event %s %v", typ, p)
	}
	res = e.req(e.host, http.MethodPatch, path, uuid.NewString(), map[string]any{"counter_id": nil, "role": "manager"})
	res.json(t, &m)
	if res.status != http.StatusOK || m.CounterID != nil || m.Role != "manager" {
		t.Fatalf("status %d member %+v", res.status, m)
	}
	typ, p := e.eventPayload(e.version())
	counterChange, _ := p["counter"].(map[string]any)
	if typ != "member_role_changed" || counterChange["from"] != float64(second) || counterChange["to"] != nil {
		t.Fatalf("event %s %v", typ, p)
	}
	host := fmt.Sprintf("/queues/%d/members/%s", e.q.ID, e.host)
	if res := e.req(e.manager, http.MethodPatch, host, uuid.NewString(), map[string]any{"counter_id": second}); res.status != http.StatusOK || !ptrIs(e.memberCounter(e.host), second) {
		t.Fatalf("assign host status = %d, body %s", res.status, res.body)
	}
	plain := e.member(e.q.ID, access.RoleStaff)
	if p := e.wantProblem(e.req(plain, http.MethodPatch, host, uuid.NewString(), map[string]any{"counter_id": nil}), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.CounterManage {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	if p := e.wantProblem(e.req(e.manager, http.MethodPatch, path, uuid.NewString(), map[string]any{"role": "staff"}), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.QueueManageMembers {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	for _, body := range []string{`{"counter_id":999999}`, `{"counter_id":0}`} {
		p := e.wantProblem(e.req(e.host, http.MethodPatch, path, uuid.NewString(), body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != "/counter_id" || p.Errors[0].Code != "not_allowed" {
			t.Errorf("%s: errors %+v", body, p.Errors)
		}
	}
}

func TestCallToCounters(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.counterID(2)
	ids := e.ids(6)

	p := e.wantProblem(e.callNext(e.staff), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.TicketAnyCounter {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	p = e.wantProblem(e.callNext(e.host), http.StatusUnprocessableEntity, "validation_failed")
	if len(p.Errors) != 1 || p.Errors[0].Pointer != "/counter_id" || p.Errors[0].Code != "required" {
		t.Fatalf("errors %+v", p.Errors)
	}
	for _, id := range []int64{999999, 0} {
		p = e.wantProblem(e.callTo(e.host, id), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Code != "not_allowed" {
			t.Fatalf("counter %d errors %+v", id, p.Errors)
		}
	}
	e.wantProblem(e.req(e.host, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), uuid.NewString(), `{"counter":1}`), http.StatusUnprocessableEntity, "validation_failed")
	e.wantProblem(e.req(e.host, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", e.q.ID), uuid.NewString(), `{`), http.StatusBadRequest, "malformed_request")
	if e.calledEvents() != 0 {
		t.Fatal("a refused call called a ticket")
	}

	got := e.called(e.callTo(e.host, second))
	if got.Ticket.ID != ids[0] || !ptrIs(got.Ticket.CounterID, second) || !ptrIs(e.counterOf(ids[0]), second) {
		t.Fatalf("ticket = %+v", got.Ticket)
	}
	if typ, p := e.eventPayload(got.Version); typ != "ticket_called" || p["counter_id"] != float64(second) {
		t.Fatalf("event %s %v", typ, p)
	}

	e.onCounter(e.staff, 1)
	got = e.called(e.callNext(e.staff))
	if !ptrIs(got.Ticket.CounterID, first) {
		t.Fatalf("staff call counter = %v", got.Ticket.CounterID)
	}
	got = e.called(e.call(e.staff, ids[3]))
	if !ptrIs(got.Ticket.CounterID, first) || len(e.counters()[0].Called) != 2 {
		t.Fatal("a second call to the same counter failed")
	}
	if p := e.wantProblem(e.callTo(e.staff, second), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.TicketAnyCounter {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	e.onCounter(e.manager, 1)
	if got := e.called(e.callTo(e.manager, second)); !ptrIs(got.Ticket.CounterID, second) {
		t.Fatal("manager could not call to another counter")
	}
}

func TestClosedCounter(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.counterID(2)
	e.onCounter(e.staff, 1)
	ids := e.ids(3)
	e.called(e.callNext(e.staff))
	path := func(id int64, action string) string { return e.counterPath(fmt.Sprintf("/%d/%s", id, action)) }

	before := e.version()
	cs := e.counterList(e.req(e.staff, http.MethodPost, path(first, "close"), uuid.NewString(), nil))
	if cs.Counters[0].State != counter.StateClosed || cs.Version != before+1 {
		t.Fatalf("list = %+v", cs)
	}
	if typ, _ := e.eventPayload(before + 1); typ != "counter_closed" {
		t.Fatalf("event %s", typ)
	}
	e.wantProblem(e.callNext(e.staff), http.StatusConflict, "counter_closed")
	e.wantProblem(e.callTo(e.host, first), http.StatusConflict, "counter_closed")
	if p := e.wantProblem(e.req(e.staff, http.MethodPost, path(first, "close"), uuid.NewString(), nil), http.StatusConflict, "invalid_transition"); p.CurrentState != "closed" {
		t.Fatalf("current_state = %s", p.CurrentState)
	}
	e.done(e.act(e.staff, actServe, ids[0], nil))

	if p := e.wantProblem(e.req(e.staff, http.MethodPost, path(second, "close"), uuid.NewString(), nil), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.TicketAnyCounter {
		t.Fatalf("required = %s", p.RequiredPermission)
	}
	e.counterList(e.req(e.manager, http.MethodPost, path(second, "close"), uuid.NewString(), nil))
	if p := e.wantProblem(e.req(e.manager, http.MethodPost, path(second, "close"), uuid.NewString(), nil), http.StatusConflict, "invalid_transition"); p.CurrentState != "closed" {
		t.Fatalf("current_state = %s", p.CurrentState)
	}
	cs = e.counterList(e.req(e.staff, http.MethodPost, path(first, "open"), uuid.NewString(), nil))
	if cs.Counters[0].State != counter.StateOpen {
		t.Fatalf("list = %+v", cs)
	}
	if typ, _ := e.eventPayload(cs.Version); typ != "counter_opened" {
		t.Fatalf("event %s", typ)
	}
	if p := e.wantProblem(e.req(e.staff, http.MethodPost, path(first, "open"), uuid.NewString(), nil), http.StatusConflict, "invalid_transition"); p.CurrentState != "open" {
		t.Fatalf("current_state = %s", p.CurrentState)
	}
	e.called(e.callNext(e.staff))
	e.wantProblem(e.req(e.staff, http.MethodPost, path(999999, "open"), uuid.NewString(), nil), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(e.stranger, http.MethodPost, path(first, "close"), uuid.NewString(), nil), http.StatusNotFound, "not_found")
	e.wantProblem(e.req(e.staff, http.MethodPost, path(first, "close"), "", nil), http.StatusBadRequest, "idempotency_key_required")
	e.wantProblem(e.req(uuid.Nil, http.MethodPost, path(first, "close"), uuid.NewString(), nil), http.StatusUnauthorized, "unauthenticated")
}

func TestCounterSingleCounterStaffOnNone(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(1)
	got := e.called(e.callNext(e.staff))
	if !ptrIs(got.Ticket.CounterID, e.counterID(1)) {
		t.Fatalf("counter = %v", got.Ticket.CounterID)
	}
	e.done(e.act(e.staff, actServe, ids[0], nil))
	e.counterList(e.req(e.staff, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/close", e.counterID(1))), uuid.NewString(), nil))
}

func TestActOnlyAtOwnCounter(t *testing.T) {
	for _, action := range []string{"start-serving", actServe, actSkip, actRemove, actMoveBack} {
		t.Run(action, func(t *testing.T) {
			e := newMemberEnv(t)
			e.withCounters(2)
			second := e.counterID(2)
			ids := e.ids(3)
			e.called(e.callTo(e.host, second))
			p := e.wantProblem(e.act(e.staff, action, ids[0], nil), http.StatusForbidden, "forbidden")
			if p.RequiredPermission != access.TicketAnyCounter {
				t.Fatalf("required = %s", p.RequiredPermission)
			}
			e.onCounter(e.staff, 1)
			e.wantProblem(e.act(e.staff, action, ids[0], nil), http.StatusForbidden, "forbidden")
			e.done(e.act(e.manager, action, ids[0], nil))

			e.called(e.callNext(e.staff))
			e.done(e.act(e.staff, action, ids[1], nil))
		})
	}
	e := newMemberEnv(t)
	e.withCounters(2)
	ids := e.ids(3)
	e.done(e.act(e.staff, actRemove, ids[0], nil))
	e.done(e.act(e.staff, actMoveBack, ids[1], map[string]any{"mode": "end"}))
}

func TestServingPerCounter(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.counterID(2)
	ids := e.ids(3)
	e.called(e.callTo(e.host, first))
	e.called(e.callTo(e.host, second))
	e.called(e.callTo(e.host, first))
	e.done(e.act(e.host, "start-serving", ids[0], nil))
	e.done(e.act(e.host, "start-serving", ids[1], nil))
	e.wantProblem(e.act(e.host, "start-serving", ids[2], nil), http.StatusConflict, "counter_busy")
	pub := e.public(e.q.Slug)
	if len(pub.ServingNumbers) != 2 || len(pub.Counters) != 2 || len(pub.Counters[0].Serving) != 1 || len(pub.Counters[1].Serving) != 1 || len(pub.Counters[0].Called) != 1 {
		t.Fatalf("public = %+v", pub)
	}
}

func TestMoveBackClearsCounterAndUndoRestoresIt(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	second := e.counterID(2)
	ids := e.ids(3)
	e.called(e.callTo(e.host, second))
	moved := e.acted(e.host, actMoveBack, ids[0], map[string]any{"mode": "end"})
	if moved.Ticket.CounterID != nil || e.counterOf(ids[0]) != nil {
		t.Fatal("move back kept the counter")
	}
	restored := e.done(e.undo(e.host, moved.Undo.Version))
	if restored.Ticket.State != stateCalled || !ptrIs(restored.Ticket.CounterID, second) {
		t.Fatalf("restored = %+v", restored.Ticket)
	}

	served := e.acted(e.host, actServe, ids[0], nil)
	e.withCounters(1)
	p := e.wantProblem(e.undo(e.host, served.Undo.Version), http.StatusConflict, "undo_not_allowed")
	if !strings.Contains(p.Detail, "removed") {
		t.Fatalf("detail = %q", p.Detail)
	}
}

func TestUndoServingChecksItsCounter(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.counterID(2)
	ids := e.ids(3)
	e.called(e.callTo(e.host, first))
	e.done(e.act(e.host, "start-serving", ids[0], nil))
	served := e.acted(e.host, actServe, ids[0], nil)
	e.called(e.callTo(e.host, second))
	e.done(e.act(e.host, "start-serving", ids[1], nil))
	restored := e.done(e.undo(e.host, served.Undo.Version))
	if restored.Ticket.State != stateServing || !ptrIs(restored.Ticket.CounterID, first) {
		t.Fatalf("restored = %+v", restored.Ticket)
	}
	again := e.acted(e.host, actServe, ids[0], nil)
	e.called(e.callTo(e.host, first))
	e.done(e.act(e.host, "start-serving", ids[2], nil))
	e.wantProblem(e.undo(e.host, again.Undo.Version), http.StatusConflict, "undo_not_allowed")
}

func TestConcurrentCallsAtTwoCounters(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	other := e.member(e.q.ID, access.RoleStaff)
	first := e.onCounter(e.staff, 1)
	second := e.onCounter(other, 2)
	e.ids(4)
	before := e.version()
	results := make([]result, 2)
	var wg sync.WaitGroup
	for i, user := range []uuid.UUID{e.staff, other} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = e.callNext(user)
		}()
	}
	wg.Wait()
	a, b := e.called(results[0]), e.called(results[1])
	if a.Ticket.ID == b.Ticket.ID || !ptrIs(a.Ticket.CounterID, first) || !ptrIs(b.Ticket.CounterID, second) {
		t.Fatalf("calls = %+v / %+v", a.Ticket, b.Ticket)
	}
	if e.version() != before+2 {
		t.Fatalf("version %d, want %d", e.version(), before+2)
	}
}

func TestJoinerSeesCounters(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	second := e.counterID(2)
	e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d/counters/%d", e.q.ID, second), uuid.NewString(), map[string]any{"name": "Window B"})
	tokens := []string{e.joined(e.q.Slug, "Rahim Uddin").Token, e.joined(e.q.Slug, "Karim").Token}
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1])}

	if v := e.view(tokens[0]); v.Ticket.Counter != nil || len(v.Queue.Counters) != 2 {
		t.Fatalf("waiting view = %+v", v)
	}
	e.called(e.callTo(e.host, second))
	e.done(e.act(e.host, "start-serving", ids[0], nil))
	e.called(e.callTo(e.host, second))

	v := e.view(tokens[0])
	if v.Ticket.Counter == nil || v.Ticket.Counter.Position != 2 || v.Ticket.Counter.Name != "Window B" {
		t.Fatalf("ticket counter = %+v", v.Ticket.Counter)
	}
	c := v.Queue.Counters[1]
	if c.Name != "Window B" || len(c.Serving) != 1 || c.Serving[0].Number != v.Ticket.Number || c.Serving[0].Name != nil || len(c.Called) != 1 {
		t.Fatalf("counter = %+v", c)
	}
	raw := string(e.ticket(tokens[1]).body)
	if strings.Contains(raw, "Rahim") || strings.Contains(raw, ticketRef(hashToken(tokens[0]))) {
		t.Fatalf("joiner view leaks another ticket: %s", raw)
	}

	e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"public_names": "first_name"})
	pub := e.public(e.q.Slug)
	if s := pub.Counters[1].Serving; len(s) != 1 || s[0].Name == nil || *s[0].Name != "Rahim" {
		t.Fatalf("serving = %+v", s)
	}
	if strings.Contains(string(e.do(http.MethodGet, "/public/queues/"+e.q.Slug, "", nil).body), "Uddin") {
		t.Fatal("public page shows more than the first name")
	}

	snap, err := e.svc.joinerSnapshot(context.Background(), e.q.ID)
	if err != nil {
		t.Fatal(err)
	}
	sv, ok := snap.view(ids[1])
	if !ok || sv.Ticket.Counter == nil || sv.Ticket.Counter.Name != "Window B" || len(sv.Queue.Counters) != 2 || *sv.Queue.Counters[1].Serving[0].Name != "Rahim" {
		t.Fatalf("stream view = %+v", sv)
	}
}

func TestDefaultIntervalSplitsAcrossOpenCounters(t *testing.T) {
	e := newMemberEnv(t)
	if d := e.dashboard(e.host); d.ServiceInterval.Seconds != 300 {
		t.Fatalf("one counter: %d", d.ServiceInterval.Seconds)
	}
	e.withCounters(2)
	if d := e.dashboard(e.host); d.ServiceInterval.Seconds != 180 {
		t.Fatalf("two counters: %d", d.ServiceInterval.Seconds)
	}
	e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/close", e.counterID(2))), uuid.NewString(), nil))
	if d := e.dashboard(e.host); d.ServiceInterval.Seconds != 300 {
		t.Fatalf("one open counter: %d", d.ServiceInterval.Seconds)
	}
	e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/close", e.counterID(1))), uuid.NewString(), nil))
	if d := e.dashboard(e.host); d.ServiceInterval.Seconds != 300 {
		t.Fatalf("no open counter: %d", d.ServiceInterval.Seconds)
	}
}

func TestCalledNotificationNamesTheCounter(t *testing.T) {
	for _, tc := range []struct {
		counters int
		want     string
	}{{1, "please come to the counter."}, {2, "please come to Window B."}} {
		t.Run(fmt.Sprint(tc.counters), func(t *testing.T) {
			e := newMemberEnvWith(t, true)
			e.withCounters(tc.counters)
			last := e.counterID(tc.counters)
			e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d/counters/%d", e.q.ID, last), uuid.NewString(), map[string]any{"name": "Window B"})
			token := e.waiting(1)[0]
			e.subscribe(token, 1)
			e.called(e.callTo(e.host, last))
			e.dueNow()
			w, ch := newFakeWorker(e, nil)
			e.runWorker(w)
			var body string
			for _, d := range ch.sent {
				if d.Trigger == notify.TriggerCalled {
					body = d.Message.Body
				}
			}
			if !strings.HasSuffix(body, tc.want) {
				t.Fatalf("body = %q, want suffix %q", body, tc.want)
			}
		})
	}
}
