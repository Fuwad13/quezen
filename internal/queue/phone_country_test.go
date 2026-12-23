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

func wantCountry(t *testing.T, label string, res result, want string) View {
	t.Helper()
	if res.status != http.StatusOK && res.status != http.StatusCreated {
		t.Fatalf("%s: status %d body %s", label, res.status, res.body)
	}
	var raw map[string]any
	res.json(t, &raw)
	got, present := raw["phone_country"]
	if !present || (want == "" && got != nil) || (want != "" && got != want) {
		t.Fatalf("%s: phone_country = %v (present %v), want %q", label, got, present, want)
	}
	var v View
	res.json(t, &v)
	return v
}

func TestCreateQueuePhoneCountry(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	for body, want := range map[string]string{
		`{"name":"Q","phone_country":"BD"}`:                          "BD",
		`{"name":"Q","phone_country":"bd"}`:                          "BD",
		`{"name":"Q","phone_country":"xK"}`:                          "XK",
		`{"name":"Q","phone_country":null}`:                          "",
		`{"name":"Q"}`:                                               "",
		`{"name":"Q","time_zone":"Asia/Dhaka"}`:                      "",
		`{"name":"Q","time_zone":"Asia/Dhaka","phone_country":"GB"}`: "GB",
	} {
		q := wantCountry(t, "create "+body, e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: body}), want)
		wantCountry(t, "get "+body, e.do(call{method: http.MethodGet, path: fmt.Sprintf("/queues/%d", q.ID), user: host}), want)
	}
}

func TestUpdateQueuePhoneCountry(t *testing.T) {
	e := newEnv(t)
	host, manager, staff := e.user("Host"), e.user("Manager"), e.user("Staff")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, manager, access.RoleManager)
	e.addMember(q.ID, staff, access.RoleStaff)
	path := fmt.Sprintf("/queues/%d", q.ID)
	version := q.Version
	for _, step := range []struct{ body, want, fields string }{
		{`{"phone_country":"bd"}`, "BD", `["phone_country"]`},
		{`{"name":"Renamed"}`, "BD", `["name"]`},
		{`{"phone_country":null}`, "", `["phone_country"]`},
		{`{"time_zone":"Asia/Dhaka","phone_country":"US"}`, "US", `["time_zone", "phone_country"]`},
	} {
		got := wantCountry(t, step.body, e.do(call{method: http.MethodPatch, path: path, user: manager, key: key(), body: step.body}), step.want)
		version++
		if got.Version != version {
			t.Fatalf("%s: version %d, want %d", step.body, got.Version, version)
		}
		evs := e.events(q.ID)
		if last := evs[len(evs)-1]; last.Type != "queue_updated" || last.Version != version || string(last.Payload) != `{"fields": `+step.fields+`}` {
			t.Fatalf("%s: event = %d %s %s", step.body, last.Version, last.Type, last.Payload)
		}
	}
	res := e.do(call{method: http.MethodPatch, path: path, user: staff, key: key(), body: `{"phone_country":"BD"}`})
	if p := res.problem(t); res.status != http.StatusForbidden || p.RequiredPermission != access.QueueUpdate {
		t.Fatalf("staff: status %d body %s", res.status, res.body)
	}
}

func TestPhoneCountryValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q", "phone_country": "BD"})
	events := len(e.events(q.ID))
	for _, code := range []string{"", " ", "B", "BGD", "+880", "880", "ZZ", "UK", "AC", "TA", " BD", "BD ", "ı", "বড"} {
		for method, path := range map[string]string{http.MethodPost: "/queues", http.MethodPatch: fmt.Sprintf("/queues/%d", q.ID)} {
			body := map[string]any{"phone_country": code}
			if method == http.MethodPost {
				body["name"] = "Q"
			}
			res := e.do(call{method: method, path: path, user: host, key: key(), body: body})
			if res.status != http.StatusUnprocessableEntity {
				t.Fatalf("%s %q: status %d body %s", method, code, res.status, res.body)
			}
			if p := res.problem(t); p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Pointer != "/phone_country" || p.Errors[0].Code != "invalid_format" {
				t.Fatalf("%s %q: problem %+v", method, code, p)
			}
		}
	}
	got := wantCountry(t, "after refusals", e.do(call{method: http.MethodGet, path: fmt.Sprintf("/queues/%d", q.ID), user: host}), "BD")
	if got.Version != q.Version || len(e.events(q.ID)) != events {
		t.Fatalf("refused patches changed the queue: %+v", got)
	}
	var queues int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM queue`).Scan(&queues); err != nil || queues != 1 {
		t.Fatalf("queues = %d, %v", queues, err)
	}
}

func TestPhoneCountryConstraint(t *testing.T) {
	e := newEnv(t)
	q := e.createQueue(e.user("Host"), map[string]any{"name": "Q"})
	for _, code := range []string{"", "bd", "B", "BGD", "B1"} {
		_, err := e.pool.Exec(context.Background(), `UPDATE queue SET phone_country = $2 WHERE id = $1`, q.ID, code)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "queue_phone_country_format" {
			t.Errorf("%q: err = %v", code, err)
		}
	}
}
