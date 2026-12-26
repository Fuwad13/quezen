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

func wantTVView(t *testing.T, label string, res result, want string) View {
	t.Helper()
	if res.status != http.StatusOK && res.status != http.StatusCreated {
		t.Fatalf("%s: status %d body %s", label, res.status, res.body)
	}
	var raw map[string]any
	res.json(t, &raw)
	if got := raw["tv_view"]; got != want {
		t.Fatalf("%s: tv_view = %v, want %q", label, got, want)
	}
	var v View
	res.json(t, &v)
	return v
}

func TestCreateQueueTVView(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	for body, want := range map[string]string{
		`{"name":"Q"}`:                      "counters",
		`{"name":"Q","tv_view":null}`:       "counters",
		`{"name":"Q","tv_view":"counters"}`: "counters",
		`{"name":"Q","tv_view":"list"}`:     "list",
	} {
		q := wantTVView(t, "create "+body, e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: body}), want)
		wantTVView(t, "get "+body, e.do(call{method: http.MethodGet, path: fmt.Sprintf("/queues/%d", q.ID), user: host}), want)
	}
}

func TestUpdateQueueTVView(t *testing.T) {
	e := newEnv(t)
	host, manager, staff := e.user("Host"), e.user("Manager"), e.user("Staff")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, manager, access.RoleManager)
	e.addMember(q.ID, staff, access.RoleStaff)
	path := fmt.Sprintf("/queues/%d", q.ID)
	version := q.Version
	for _, step := range []struct{ body, want, payload string }{
		{`{"tv_view":"list"}`, "list", `{"fields": ["tv_view"]}`},
		{`{"name":"Renamed"}`, "list", `{"fields": ["name"]}`},
		{`{"counter_count":2,"tv_view":"counters"}`, "counters", `{"fields": ["counter_count", "tv_view"], "counter_count": {"to": 2, "from": 1}}`},
		{`{"public_names":"first_name","tv_view":"list"}`, "list", `{"fields": ["public_names", "tv_view"]}`},
	} {
		got := wantTVView(t, step.body, e.do(call{method: http.MethodPatch, path: path, user: manager, key: key(), body: step.body}), step.want)
		version++
		if got.Version != version {
			t.Fatalf("%s: version %d, want %d", step.body, got.Version, version)
		}
		evs := e.events(q.ID)
		if last := evs[len(evs)-1]; last.Type != "queue_updated" || last.Version != version || string(last.Payload) != step.payload {
			t.Fatalf("%s: event = %d %s %s", step.body, last.Version, last.Type, last.Payload)
		}
	}
	res := e.do(call{method: http.MethodPatch, path: path, user: staff, key: key(), body: `{"tv_view":"counters"}`})
	if p := res.problem(t); res.status != http.StatusForbidden || p.RequiredPermission != access.QueueUpdate {
		t.Fatalf("staff: status %d body %s", res.status, res.body)
	}
}

func TestTVViewValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q", "tv_view": "list"})
	events := len(e.events(q.ID))
	path := fmt.Sprintf("/queues/%d", q.ID)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/queues", `{"name":"Q","tv_view":""}`},
		{http.MethodPost, "/queues", `{"name":"Q","tv_view":"board"}`},
		{http.MethodPost, "/queues", `{"name":"Q","tv_view":"List"}`},
		{http.MethodPatch, path, `{"tv_view":""}`},
		{http.MethodPatch, path, `{"tv_view":"board"}`},
		{http.MethodPatch, path, `{"tv_view":"List"}`},
		{http.MethodPatch, path, `{"tv_view":null}`},
	} {
		res := e.do(call{method: tc.method, path: tc.path, user: host, key: key(), body: tc.body})
		if res.status != http.StatusUnprocessableEntity {
			t.Fatalf("%s %s: status %d body %s", tc.method, tc.body, res.status, res.body)
		}
		if p := res.problem(t); p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Pointer != "/tv_view" || p.Errors[0].Code != "not_allowed" {
			t.Fatalf("%s %s: problem %+v", tc.method, tc.body, p)
		}
	}
	got := wantTVView(t, "after refusals", e.do(call{method: http.MethodGet, path: path, user: host}), "list")
	if got.Version != q.Version || len(e.events(q.ID)) != events {
		t.Fatalf("refused patches changed the queue: %+v", got)
	}
}

func TestTVViewConstraint(t *testing.T) {
	e := newEnv(t)
	q := e.createQueue(e.user("Host"), map[string]any{"name": "Q"})
	for _, view := range []string{"", "board", "List"} {
		_, err := e.pool.Exec(context.Background(), `UPDATE queue SET tv_view = $2 WHERE id = $1`, q.ID, view)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "queue_tv_view_valid" {
			t.Errorf("%q: err = %v", view, err)
		}
	}
}
