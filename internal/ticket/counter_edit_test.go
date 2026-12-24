package ticket

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
)

func (e *memberEnv) addCounter(user uuid.UUID, body any) result {
	e.t.Helper()
	return e.req(user, http.MethodPost, e.counterPath(""), uuid.NewString(), body)
}

func (e *memberEnv) deleteCounter(user uuid.UUID, id int64) result {
	e.t.Helper()
	return e.req(user, http.MethodDelete, e.counterPath(fmt.Sprintf("/%d", id)), uuid.NewString(), nil)
}

func (e *memberEnv) closeCounter(id int64) {
	e.t.Helper()
	e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/close", id)), uuid.NewString(), nil))
}

func (e *memberEnv) renameCounter(id int64, name string) {
	e.t.Helper()
	e.counterList(e.req(e.host, http.MethodPatch, e.counterPath(fmt.Sprintf("/%d", id)), uuid.NewString(), map[string]any{"name": name}))
}

func counterNames(cs []counter.Counter) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.Name
	}
	return out
}

func (e *memberEnv) wantNames(cs []counter.Counter, names ...string) {
	e.t.Helper()
	if !reflect.DeepEqual(counterNames(cs), names) {
		e.t.Fatalf("counters = %v, want %v", counterNames(cs), names)
	}
	for i, c := range cs {
		if int(c.Position) != i+1 {
			e.t.Fatalf("%s is at position %d, want %d", c.Name, c.Position, i+1)
		}
	}
}

func TestAddCounter(t *testing.T) {
	e := newOffCounterEnv(t, false)
	before, first := e.version(), e.counters()[0]
	got := e.counterList(e.addCounter(e.manager, nil))
	e.wantNames(got.Counters, "Counter 1", "Counter 2")
	if got.Version != before+1 || e.version() != before+1 || !reflect.DeepEqual(got.Counters[0], first) {
		t.Fatalf("list = %+v", got)
	}
	added := got.Counters[1]
	if added.State != counter.StateOpen || len(added.Members) != 0 {
		t.Fatalf("added = %+v", added)
	}
	typ, p := e.eventPayload(got.Version)
	want := map[string]any{"from": 1.0, "to": 2.0, "added": map[string]any{"id": float64(added.ID), "name": "Counter 2"}}
	if typ != "counters_changed" || !reflect.DeepEqual(p, want) {
		t.Fatalf("event %s %v, want %v", typ, p, want)
	}
	e.wantNames(e.counterList(e.addCounter(e.host, map[string]any{"name": "  Pharmacy  "})).Counters, "Counter 1", "Counter 2", "Pharmacy")
	e.wantNames(e.counterList(e.addCounter(e.host, map[string]any{})).Counters, "Counter 1", "Counter 2", "Pharmacy", "Counter 4")
}

func TestAddCounterValidation(t *testing.T) {
	e := newOffCounterEnv(t, false)
	before := e.version()
	for body, code := range map[string]string{
		`{"name":""}`:    "required",
		`{"name":"   "}`: "required",
		`{"name":"` + strings.Repeat("x", 25) + `"}`: "too_long",
		`{"title":"A"}`: "unknown_field",
	} {
		p := e.wantProblem(e.addCounter(e.host, body), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Code != code {
			t.Errorf("%s: errors %+v, want %s", body, p.Errors, code)
		}
	}
	e.wantProblem(e.addCounter(e.host, `{`), http.StatusBadRequest, "malformed_request")
	if e.version() != before || len(e.counters()) != 1 {
		t.Fatal("a refused add changed the queue")
	}
	e.wantNames(e.counterList(e.addCounter(e.host, map[string]any{"name": strings.Repeat("é", 24)})).Counters, "Counter 1", strings.Repeat("é", 24))
}

func TestAddAndDeleteCounterAccess(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(2)
	path := e.counterPath(fmt.Sprintf("/%d", e.counterID(2)))
	before := e.version()
	for name, c := range map[string]struct{ method, path string }{
		"add":    {http.MethodPost, e.counterPath("")},
		"delete": {http.MethodDelete, path},
	} {
		t.Run(name, func(t *testing.T) {
			if p := e.wantProblem(e.req(e.staff, c.method, c.path, uuid.NewString(), nil), http.StatusForbidden, "forbidden"); p.RequiredPermission != access.CounterManage {
				t.Errorf("required = %s", p.RequiredPermission)
			}
			e.wantProblem(e.req(e.stranger, c.method, c.path, uuid.NewString(), nil), http.StatusNotFound, "not_found")
			e.wantProblem(e.req(uuid.Nil, c.method, c.path, uuid.NewString(), nil), http.StatusUnauthorized, "unauthenticated")
			e.wantProblem(e.req(e.host, c.method, c.path, "", nil), http.StatusBadRequest, "idempotency_key_required")
		})
	}
	if e.version() != before {
		t.Fatal("a refused request changed the queue")
	}
}

func TestAddAndDeleteCounterRetries(t *testing.T) {
	e := newOffCounterEnv(t, false)
	key := uuid.NewString()
	first := e.req(e.host, http.MethodPost, e.counterPath(""), key, nil)
	second := e.counterList(first).Counters[1].ID
	again := e.req(e.host, http.MethodPost, e.counterPath(""), key, nil)
	if again.status != http.StatusOK || !sameJSON(t, first.body, again.body) || len(e.counters()) != 2 {
		t.Fatalf("add replay %d %s, counters %d", again.status, again.body, len(e.counters()))
	}
	e.wantProblem(e.req(e.host, http.MethodPost, e.counterPath(""), key, map[string]any{"name": "Other"}), http.StatusUnprocessableEntity, "idempotency_key_reused")

	e.withCounters(3)
	key = uuid.NewString()
	path := e.counterPath(fmt.Sprintf("/%d", second))
	first = e.req(e.host, http.MethodDelete, path, key, nil)
	e.counterList(first)
	again = e.req(e.host, http.MethodDelete, path, key, nil)
	if again.status != http.StatusOK || !sameJSON(t, first.body, again.body) || len(e.counters()) != 2 {
		t.Fatalf("delete replay %d %s, counters %d", again.status, again.body, len(e.counters()))
	}
}

func TestAddAndDeleteCounterBusyQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newOffCounterEnv(t, false)
	e.withCounters(2)
	second := e.counterID(2)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, e.q.ID); err != nil {
		t.Fatal(err)
	}
	for _, res := range []result{e.addCounter(e.host, nil), e.deleteCounter(e.host, second)} {
		e.wantProblem(res, http.StatusServiceUnavailable, "queue_busy")
		if res.header.Get("Retry-After") != "1" {
			t.Errorf("Retry-After %q", res.header.Get("Retry-After"))
		}
	}
}

func TestAddCounterLimit(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(counter.MaxCounters)
	before := e.version()
	e.wantProblem(e.addCounter(e.host, nil), http.StatusConflict, "counter_limit")
	if e.version() != before || len(e.counters()) != counter.MaxCounters {
		t.Fatal("a refused add changed the queue")
	}
}

func TestConcurrentCounterAdds(t *testing.T) {
	for from, wantOK := range map[int]int{3: 2, 4: 1} {
		t.Run(fmt.Sprintf("from %d", from), func(t *testing.T) {
			e := newOffCounterEnv(t, false)
			e.withCounters(from)
			results := make([]result, 2)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i, user := range []uuid.UUID{e.host, e.manager} {
				wg.Go(func() {
					<-start
					results[i] = e.addCounter(user, nil)
				})
			}
			close(start)
			wg.Wait()
			ok := 0
			for _, res := range results {
				if res.status == http.StatusOK {
					ok++
					continue
				}
				e.wantProblem(res, http.StatusConflict, "counter_limit")
			}
			if ok != wantOK {
				t.Fatalf("%d adds succeeded, want %d", ok, wantOK)
			}
			e.wantNames(e.counters(), "Counter 1", "Counter 2", "Counter 3", "Counter 4", "Counter 5")
		})
	}
}

func TestDeleteCounterClosesTheGap(t *testing.T) {
	for position := 1; position <= 4; position++ {
		t.Run(fmt.Sprintf("position %d of 4", position), func(t *testing.T) {
			e := newOffCounterEnv(t, false)
			e.withCounters(4)
			ids := e.ids(1)
			serving := position%4 + 1
			at := e.onCounter(e.staff, serving)
			e.called(e.callTo(e.staff, at))
			e.done(e.act(e.staff, "start-serving", ids[0], nil))
			e.closeCounter(e.counterID(serving%4 + 1))
			before := e.counters()
			removed := before[position-1]

			got := e.counterList(e.deleteCounter(e.manager, removed.ID))
			want := append(append([]counter.Counter{}, before[:position-1]...), before[position:]...)
			for i := range want {
				want[i].Position = int32(i + 1)
			}
			if !reflect.DeepEqual(got.Counters, want) || !reflect.DeepEqual(e.counters(), want) {
				t.Fatalf("counters\n%+v\nwant\n%+v", got.Counters, want)
			}
			typ, p := e.eventPayload(got.Version)
			wantPayload := map[string]any{"from": 4.0, "to": 3.0, "removed": map[string]any{"id": float64(removed.ID), "name": removed.Name}}
			if typ != "counters_changed" || !reflect.DeepEqual(p, wantPayload) || got.Version != e.version() {
				t.Fatalf("event %s %v, want %v", typ, p, wantPayload)
			}

			added := e.counterList(e.addCounter(e.host, nil))
			if added.Version != got.Version+1 || len(added.Counters) != 4 || !reflect.DeepEqual(added.Counters[:3], want) {
				t.Fatalf("after adding again %+v", added)
			}
			if last := added.Counters[3]; last.Position != 4 || last.ID == removed.ID {
				t.Fatalf("added %+v", last)
			}
		})
	}
}

func TestDefaultCounterNamesDoNotRepeat(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(3)
	e.counterList(e.deleteCounter(e.host, e.counterID(2)))
	e.wantNames(e.counterList(e.addCounter(e.host, nil)).Counters, "Counter 1", "Counter 3", "Counter 4")

	e.counterList(e.deleteCounter(e.host, e.counterID(2)))
	e.renameCounter(e.counterID(1), "counter 3")
	e.withCounters(4)
	e.wantNames(e.counters(), "counter 3", "Counter 4", "Counter 5", "Counter 6")
}

func TestDeleteCounterRefused(t *testing.T) {
	e := newOffCounterEnv(t, false)
	refused := func(id int64, status int, code string) {
		t.Helper()
		before, version := e.counters(), e.version()
		e.wantProblem(e.deleteCounter(e.host, id), status, code)
		if e.version() != version || !reflect.DeepEqual(e.counters(), before) {
			t.Fatal("a refused delete changed the queue")
		}
	}
	refused(e.counterID(1), http.StatusConflict, "last_counter")

	e.withCounters(3)
	second := e.onCounter(e.staff, 2)
	id := e.ids(1)[0]
	e.called(e.callTo(e.staff, second))
	refused(second, http.StatusConflict, "counter_busy")
	e.done(e.act(e.staff, "start-serving", id, nil))
	refused(second, http.StatusConflict, "counter_busy")

	other := e.queue(0)
	refused(int64(e.count(`SELECT id FROM counter WHERE queue_id = $1`, other.ID)), http.StatusNotFound, "not_found")
	refused(999999, http.StatusNotFound, "not_found")
	third := e.counterID(3)
	e.counterList(e.deleteCounter(e.host, third))
	refused(third, http.StatusNotFound, "not_found")
	e.wantProblem(e.req(e.host, http.MethodDelete, e.counterPath("/x"), uuid.NewString(), nil), http.StatusNotFound, "not_found")
}

func TestDeleteCounterWithMembers(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(3)
	second := e.onCounter(e.staff, 2)
	e.onCounter(e.manager, 2)
	third := e.onCounter(e.host, 3)
	e.counterList(e.deleteCounter(e.host, second))
	if e.memberCounter(e.staff) != nil || e.memberCounter(e.manager) != nil {
		t.Fatal("members stayed on the deleted counter")
	}
	if !ptrIs(e.memberCounter(e.host), third) {
		t.Fatal("a member of another counter was moved")
	}
	if d := e.dashboard(e.staff); d.MyCounterID != nil || len(d.Counters) != 2 {
		t.Fatalf("dashboard my_counter_id %v, counters %d", d.MyCounterID, len(d.Counters))
	}
	e.wantNotAtCounter(e.callNext(e.staff))
}

func TestHistoryKeepsADeletedCounter(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(2)
	first := e.onCounter(e.staff, 1)
	e.renameCounter(first, "Pharmacy")
	id := e.ids(1)[0]
	e.called(e.callTo(e.staff, first))
	served := e.done(e.act(e.staff, actServe, id, nil))
	e.counterList(e.deleteCounter(e.host, first))
	if c := e.rowOf(e.history(nil), id).Counter; c == nil || c.ID != first || c.Name != "Pharmacy" {
		t.Fatalf("history counter = %+v", c)
	}
	e.wantProblem(e.undo(e.staff, served.Version), http.StatusConflict, "undo_not_allowed")
}

func TestStreamsCarryCounterChanges(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	pub := s.open("/public/queues/" + row.Slug + "/stream")
	dash := s.openDashboard(s.host, row.ID)
	pub.expect(live.TypeSnapshot)
	dash.expect(live.TypeSnapshot)
	step := func(method, suffix string, want ...string) {
		t.Helper()
		res := s.doAs(caller{user: s.host}, method, fmt.Sprintf("/queues/%d/counters%s", row.ID, suffix), uuid.NewString(), nil)
		if res.status != http.StatusOK {
			t.Fatalf("%s status = %d, body %s", method, res.status, res.body)
		}
		var names []string
		for _, c := range publicOf(t, pub.expect(live.TypeView)).View.Counters {
			names = append(names, c.Name)
		}
		if got := counterNames(dashboardOf(t, dash.expect(live.TypeView)).View.Counters); !reflect.DeepEqual(names, want) || !reflect.DeepEqual(got, want) {
			t.Fatalf("streams show %v and %v, want %v", names, got, want)
		}
	}
	step(http.MethodPost, "", "Counter 1", "Counter 2")
	step(http.MethodDelete, fmt.Sprintf("/%d", s.count(`SELECT id FROM counter WHERE queue_id = $1 AND position = 1`, row.ID)), "Counter 2")
}
