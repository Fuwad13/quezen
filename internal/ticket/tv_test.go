package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
)

type rawCounter struct {
	Called        json.RawMessage `json:"called"`
	CalledTickets json.RawMessage `json:"called_tickets"`
}

func rawCounters(t *testing.T, queue json.RawMessage) []rawCounter {
	t.Helper()
	var out struct {
		Counters []rawCounter `json:"counters"`
	}
	if err := json.Unmarshal(queue, &out); err != nil {
		t.Fatal(err)
	}
	return out.Counters
}

func (e *memberEnv) patchQueue(body map[string]any) {
	e.t.Helper()
	if res := e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), body); res.status != http.StatusOK {
		e.t.Fatalf("patch %v status = %d, body %s", body, res.status, res.body)
	}
}

func TestCalledTicketsOnPublicCounters(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(2)
	e.onCounter(e.host, 1)
	first, second := e.joined(e.q.Slug, "Rahim Uddin"), e.joined(e.q.Slug, "Nusrat Jahan")
	e.called(e.call(e.host, e.ticketID(second.Token)))
	e.called(e.call(e.host, e.ticketID(first.Token)))
	a, b := second.Ticket.Number, first.Ticket.Number

	check := func(label, want string) {
		t.Helper()
		var joiner struct {
			Queue json.RawMessage `json:"queue"`
		}
		e.ticket(first.Token).json(t, &joiner)
		snap, err := e.svc.joinerSnapshot(context.Background(), e.q.ID)
		if err != nil {
			t.Fatal(err)
		}
		streamed, ok := snap.view(e.ticketID(first.Token))
		if !ok {
			t.Fatal("no stream view")
		}
		for source, raw := range map[string]json.RawMessage{
			"public": e.do(http.MethodGet, "/public/queues/"+e.q.Slug, "", nil).body,
			"joiner": joiner.Queue,
			"stream": json.RawMessage(mustJSON(t, streamed.Queue)),
		} {
			cs := rawCounters(t, raw)
			if len(cs) != 2 {
				t.Fatalf("%s %s: counters = %d", label, source, len(cs))
			}
			if got := string(cs[0].CalledTickets); got != want {
				t.Errorf("%s %s: called_tickets = %s, want %s", label, source, got, want)
			}
			if got, want := string(cs[0].Called), fmt.Sprintf("[%d,%d]", a, b); got != want {
				t.Errorf("%s %s: called = %s, want %s", label, source, got, want)
			}
			if got := string(cs[1].CalledTickets); got != "[]" {
				t.Errorf("%s %s: idle called_tickets = %s, want []", label, source, got)
			}
			if s := string(raw); strings.Contains(s, "Uddin") || strings.Contains(s, "Jahan") {
				t.Errorf("%s %s: shows more than a first name: %s", label, source, s)
			}
		}
	}
	numbers := fmt.Sprintf(`[{"number":%d},{"number":%d}]`, a, b)
	check("default", numbers)
	e.patchQueue(map[string]any{"public_names": "first_name"})
	check("first_name", fmt.Sprintf(`[{"number":%d,"name":"Nusrat"},{"number":%d,"name":"Rahim"}]`, a, b))
	e.patchQueue(map[string]any{"public_names": "none"})
	check("none", numbers)
}

func TestTVViewOnPublicQueueAndStream(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	path := "/public/queues/" + row.Slug
	tvView := func(label string, raw json.RawMessage, want string) {
		t.Helper()
		var v struct {
			TVView string `json:"tv_view"`
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatal(err)
		}
		if v.TVView != want {
			t.Fatalf("%s: tv_view = %q, want %q", label, v.TVView, want)
		}
	}
	viewOf := func(e sse) json.RawMessage {
		t.Helper()
		var m struct {
			View json.RawMessage `json:"view"`
		}
		if err := json.Unmarshal([]byte(e.data), &m); err != nil {
			t.Fatal(err)
		}
		return m.View
	}
	tvView("public default", s.do(http.MethodGet, path, "", nil).body, "counters")
	st := s.open(path + "/stream")
	tvView("snapshot", viewOf(st.expect(live.TypeSnapshot)), "counters")
	for _, want := range []string{"list", "counters"} {
		res := s.doAs(caller{user: s.host}, http.MethodPatch, fmt.Sprintf("/queues/%d", row.ID), uuid.NewString(), map[string]any{"tv_view": want})
		if res.status != http.StatusOK {
			t.Fatalf("patch status = %d, body %s", res.status, res.body)
		}
		tvView("stream after "+want, viewOf(st.expect(live.TypeView)), want)
		tvView("public after "+want, s.do(http.MethodGet, path, "", nil).body, want)
	}
}
