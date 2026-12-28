package queue

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/jackc/pgx/v5/pgconn"
)

func wantWaitDisplay(t *testing.T, label string, res result, want string) View {
	t.Helper()
	if res.status != http.StatusOK && res.status != http.StatusCreated {
		t.Fatalf("%s: status %d body %s", label, res.status, res.body)
	}
	var raw map[string]any
	res.json(t, &raw)
	if got := raw["wait_display"]; got != want {
		t.Fatalf("%s: wait_display = %v, want %q", label, got, want)
	}
	var v View
	res.json(t, &v)
	return v
}

func TestCreateQueueWaitDisplay(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	for body, want := range map[string]string{
		`{"name":"Q"}`:                         "range",
		`{"name":"Q","wait_display":null}`:     "range",
		`{"name":"Q","wait_display":"range"}`:  "range",
		`{"name":"Q","wait_display":"single"}`: "single",
	} {
		q := wantWaitDisplay(t, "create "+body, e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: body}), want)
		wantWaitDisplay(t, "get "+body, e.do(call{method: http.MethodGet, path: fmt.Sprintf("/queues/%d", q.ID), user: host}), want)
	}
}

func TestUpdateQueueWaitDisplay(t *testing.T) {
	e := newEnv(t)
	host, manager, staff := e.user("Host"), e.user("Manager"), e.user("Staff")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, manager, access.RoleManager)
	e.addMember(q.ID, staff, access.RoleStaff)
	path := fmt.Sprintf("/queues/%d", q.ID)
	version := q.Version
	for _, step := range []struct{ body, want, payload string }{
		{`{"wait_display":"single"}`, "single", `{"fields": ["wait_display"]}`},
		{`{"name":"Renamed"}`, "single", `{"fields": ["name"]}`},
		{`{"counter_count":2,"wait_display":"range"}`, "range", `{"fields": ["counter_count", "wait_display"], "counter_count": {"to": 2, "from": 1}}`},
		{`{"public_names":"first_name","wait_display":"single"}`, "single", `{"fields": ["public_names", "wait_display"]}`},
	} {
		got := wantWaitDisplay(t, step.body, e.do(call{method: http.MethodPatch, path: path, user: manager, key: key(), body: step.body}), step.want)
		version++
		if got.Version != version {
			t.Fatalf("%s: version %d, want %d", step.body, got.Version, version)
		}
		evs := e.events(q.ID)
		if last := evs[len(evs)-1]; last.Type != "queue_updated" || last.Version != version || string(last.Payload) != step.payload {
			t.Fatalf("%s: event = %d %s %s", step.body, last.Version, last.Type, last.Payload)
		}
	}
	res := e.do(call{method: http.MethodPatch, path: path, user: staff, key: key(), body: `{"wait_display":"range"}`})
	if p := res.problem(t); res.status != http.StatusForbidden || p.RequiredPermission != access.QueueUpdate {
		t.Fatalf("staff: status %d body %s", res.status, res.body)
	}
}

func TestWaitDisplayValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q", "wait_display": "single"})
	events := len(e.events(q.ID))
	path := fmt.Sprintf("/queues/%d", q.ID)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/queues", `{"name":"Q","wait_display":""}`},
		{http.MethodPost, "/queues", `{"name":"Q","wait_display":"both"}`},
		{http.MethodPost, "/queues", `{"name":"Q","wait_display":"Single"}`},
		{http.MethodPatch, path, `{"wait_display":""}`},
		{http.MethodPatch, path, `{"wait_display":"both"}`},
		{http.MethodPatch, path, `{"wait_display":"Single"}`},
		{http.MethodPatch, path, `{"wait_display":null}`},
	} {
		res := e.do(call{method: tc.method, path: tc.path, user: host, key: key(), body: tc.body})
		if res.status != http.StatusUnprocessableEntity {
			t.Fatalf("%s %s: status %d body %s", tc.method, tc.body, res.status, res.body)
		}
		if p := res.problem(t); p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Pointer != "/wait_display" || p.Errors[0].Code != "not_allowed" {
			t.Fatalf("%s %s: problem %+v", tc.method, tc.body, p)
		}
	}
	got := wantWaitDisplay(t, "after refusals", e.do(call{method: http.MethodGet, path: path, user: host}), "single")
	if got.Version != q.Version || len(e.events(q.ID)) != events {
		t.Fatalf("refused patches changed the queue: %+v", got)
	}
}

func TestWaitDisplayConstraint(t *testing.T) {
	e := newEnv(t)
	q := e.createQueue(e.user("Host"), map[string]any{"name": "Q"})
	for _, view := range []string{"", "both", "Single"} {
		_, err := e.pool.Exec(context.Background(), `UPDATE queue SET wait_display = $2 WHERE id = $1`, q.ID, view)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "queue_wait_display_valid" {
			t.Errorf("%q: err = %v", view, err)
		}
	}
}
