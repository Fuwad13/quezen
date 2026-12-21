package queue

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCreateQueueNumberFormat(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")

	plain := e.createQueue(host, map[string]any{"name": "Plain"})
	if plain.NumberFormat != (ticketfmt.Format{Prefix: "", Digits: 1}) {
		t.Errorf("default format = %+v", plain.NumberFormat)
	}
	nulled := e.createQueue(host, `{"name":"Nulled","number_format":null}`)
	if nulled.NumberFormat != (ticketfmt.Format{Prefix: "", Digits: 1}) {
		t.Errorf("null format = %+v", nulled.NumberFormat)
	}

	q := e.createQueue(host, map[string]any{"name": "Lettered", "number_format": map[string]any{"prefix": "a", "digits": 3}})
	if q.NumberFormat != (ticketfmt.Format{Prefix: "A", Digits: 3}) {
		t.Errorf("created format = %+v", q.NumberFormat)
	}
	var prefix string
	var digits int16
	if err := e.pool.QueryRow(context.Background(), `SELECT number_prefix, number_digits FROM queue WHERE id = $1`, q.ID).Scan(&prefix, &digits); err != nil {
		t.Fatal(err)
	}
	if prefix != "A" || digits != 3 {
		t.Errorf("stored = %q %d", prefix, digits)
	}

	res := e.do(call{method: http.MethodGet, path: fmt.Sprintf("/queues/%d", q.ID), user: host})
	var got View
	res.json(t, &got)
	if got.NumberFormat != (ticketfmt.Format{Prefix: "A", Digits: 3}) {
		t.Errorf("get format = %+v", got.NumberFormat)
	}
}

func TestUpdateQueueNumberFormat(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	path := fmt.Sprintf("/queues/%d", q.ID)
	before := len(e.events(q.ID))

	res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":{"prefix":"b7","digits":4}}`})
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var got View
	res.json(t, &got)
	if got.NumberFormat != (ticketfmt.Format{Prefix: "B7", Digits: 4}) || got.Version != q.Version+1 || got.Name != "Q" {
		t.Errorf("updated = %+v", got)
	}
	evs := e.events(q.ID)
	if len(evs) != before+1 {
		t.Fatalf("events = %d, want %d", len(evs), before+1)
	}
	last := evs[len(evs)-1]
	if last.Type != "queue_updated" || last.Version != got.Version || string(last.Payload) != `{"fields": ["number_format"]}` {
		t.Errorf("event = %d %s %s", last.Version, last.Type, last.Payload)
	}

	res = e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":{"prefix":"","digits":1}}`})
	got = View{}
	res.json(t, &got)
	if got.NumberFormat != (ticketfmt.Format{Prefix: "", Digits: 1}) || got.Version != q.Version+2 {
		t.Errorf("cleared = %+v", got)
	}

	res = e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"name":"Renamed"}`})
	got = View{}
	res.json(t, &got)
	if got.NumberFormat != (ticketfmt.Format{Prefix: "", Digits: 1}) || got.Name != "Renamed" {
		t.Errorf("other patch changed the format: %+v", got)
	}
}

func TestNumberFormatValidation(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	path := fmt.Sprintf("/queues/%d", q.ID)
	cases := []struct {
		name    string
		format  string
		pointer string
		code    string
	}{
		{"four characters", `{"prefix":"ABCD","digits":3}`, "/number_format/prefix", "too_long"},
		{"symbol", `{"prefix":"A-","digits":3}`, "/number_format/prefix", "invalid_format"},
		{"space", `{"prefix":"A ","digits":3}`, "/number_format/prefix", "invalid_format"},
		{"non ascii letter", `{"prefix":"É","digits":3}`, "/number_format/prefix", "invalid_format"},
		{"digits zero", `{"prefix":"A","digits":0}`, "/number_format/digits", "out_of_range"},
		{"digits six", `{"prefix":"A","digits":6}`, "/number_format/digits", "out_of_range"},
		{"missing prefix", `{"digits":3}`, "/number_format/prefix", "required"},
		{"missing digits", `{"prefix":"A"}`, "/number_format/digits", "required"},
		{"empty object", `{}`, "/number_format/prefix", "required"},
		{"unknown field", `{"prefix":"A","digits":3,"suffix":"Z"}`, "/suffix", "unknown_field"},
	}
	check := func(t *testing.T, res result, pointer, code string) {
		t.Helper()
		if res.status != http.StatusUnprocessableEntity {
			t.Fatalf("status = %d, body %s", res.status, res.body)
		}
		p := res.problem(t)
		if p.Code != "validation_failed" || len(p.Errors) == 0 || p.Errors[0].Pointer != pointer || p.Errors[0].Code != code {
			t.Errorf("problem = %+v", p)
		}
	}
	for _, tc := range cases {
		t.Run("create "+tc.name, func(t *testing.T) {
			res := e.do(call{method: http.MethodPost, path: "/queues", user: host, key: key(), body: `{"name":"Q","number_format":` + tc.format + `}`})
			check(t, res, tc.pointer, tc.code)
		})
		t.Run("update "+tc.name, func(t *testing.T) {
			res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":` + tc.format + `}`})
			check(t, res, tc.pointer, tc.code)
		})
	}
	t.Run("update null", func(t *testing.T) {
		res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":null}`})
		check(t, res, "/number_format", "not_allowed")
	})
	t.Run("both fields wrong", func(t *testing.T) {
		res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":{"prefix":"ABCD","digits":9}}`})
		p := res.problem(t)
		if len(p.Errors) != 2 || p.Errors[0].Pointer != "/number_format/prefix" || p.Errors[1].Pointer != "/number_format/digits" {
			t.Errorf("problem = %+v", p)
		}
	})
	t.Run("wrong type", func(t *testing.T) {
		res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"number_format":{"prefix":"A","digits":"3"}}`})
		if res.status != http.StatusBadRequest || res.problem(t).Code != "malformed_request" {
			t.Errorf("status %d body %s", res.status, res.body)
		}
	})

	var version int64
	var prefix string
	var digits int16
	if err := e.pool.QueryRow(context.Background(), `SELECT version, number_prefix, number_digits FROM queue WHERE id = $1`, q.ID).Scan(&version, &prefix, &digits); err != nil {
		t.Fatal(err)
	}
	if version != q.Version || prefix != "" || digits != 1 {
		t.Errorf("refused patches changed the queue: version %d format %q %d", version, prefix, digits)
	}
}

func TestNumberFormatConstraints(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	cases := []struct {
		set        string
		constraint string
	}{
		{"number_prefix = 'ABCD'", "queue_number_prefix_format"},
		{"number_prefix = 'a'", "queue_number_prefix_format"},
		{"number_prefix = 'A-'", "queue_number_prefix_format"},
		{"number_digits = 0", "queue_number_digits_range"},
		{"number_digits = 6", "queue_number_digits_range"},
	}
	for _, tc := range cases {
		_, err := e.pool.Exec(context.Background(), `UPDATE queue SET `+tc.set+` WHERE id = $1`, q.ID)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != tc.constraint {
			t.Errorf("%s: err = %v", tc.set, err)
		}
	}
	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET number_prefix = 'Z9X', number_digits = 5 WHERE id = $1`, q.ID); err != nil {
		t.Errorf("valid format refused: %v", err)
	}
}
