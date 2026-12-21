package queue

import (
	"fmt"
	"net/http"
	"testing"
)

func TestShowFullPhoneIsDeprecated(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	for _, body := range []any{
		map[string]any{"name": "Off", "show_full_phone": false},
		map[string]any{"name": "On", "show_full_phone": true},
		map[string]any{"name": "Absent"},
	} {
		if q := e.createQueue(host, body); !q.ShowFullPhone {
			t.Errorf("create %v: show_full_phone = false", body)
		}
	}

	q := e.createQueue(host, map[string]any{"name": "Q"})
	path := fmt.Sprintf("/queues/%d", q.ID)
	events := len(e.events(q.ID))
	for _, body := range []string{`{"show_full_phone":false}`, `{"show_full_phone":true}`} {
		res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: body})
		if res.status != http.StatusOK {
			t.Fatalf("%s: status %d body %s", body, res.status, res.body)
		}
		var got View
		res.json(t, &got)
		if got.Version != q.Version || !got.ShowFullPhone || got.Name != "Q" {
			t.Errorf("%s: answer = %+v", body, got)
		}
	}
	if n := len(e.events(q.ID)); n != events {
		t.Fatalf("a show_full_phone-only patch wrote %d events", n-events)
	}

	res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"show_full_phone":false,"name":"Renamed"}`})
	var got View
	res.json(t, &got)
	if res.status != http.StatusOK || got.Version != q.Version+1 || !got.ShowFullPhone || got.Name != "Renamed" {
		t.Fatalf("mixed patch: %d %+v", res.status, got)
	}
	evs := e.events(q.ID)
	if last := evs[len(evs)-1]; last.Type != "queue_updated" || string(last.Payload) != `{"fields": ["name"]}` {
		t.Fatalf("event = %s %s", last.Type, last.Payload)
	}

	stranger := e.user("Stranger")
	if res := e.do(call{method: http.MethodPatch, path: path, user: stranger, key: key(), body: `{"show_full_phone":true}`}); res.status != http.StatusNotFound {
		t.Errorf("stranger: status %d", res.status)
	}
	if res := e.do(call{method: http.MethodPatch, path: path, user: host, body: `{"show_full_phone":true}`}); res.status != http.StatusBadRequest {
		t.Errorf("no key: status %d", res.status)
	}
	if res := e.do(call{method: http.MethodPatch, path: path, user: host, key: key(), body: `{"show_full_phone":null}`}); res.status != http.StatusUnprocessableEntity {
		t.Errorf("null: status %d", res.status)
	}
}
