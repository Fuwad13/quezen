package ticket

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
)

type waitDisplayBody struct {
	WaitDisplay string `json:"wait_display"`
	EWT         ewt    `json:"ewt"`
	Ticket      struct {
		EWT ewt `json:"ewt"`
	} `json:"ticket"`
	Queue struct {
		WaitDisplay string `json:"wait_display"`
	} `json:"queue"`
}

func TestWaitDisplayReachesEveryView(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	s.joined(row.Slug, "First")
	guest := s.joined(row.Slug, "Second")
	user := s.user("Third")
	joined := s.joinAs(user, row.Slug, uuid.NewString(), map[string]any{})
	if joined.status != http.StatusCreated {
		t.Fatalf("join status = %d, body %s", joined.status, joined.body)
	}

	decode := func(raw []byte) waitDisplayBody {
		t.Helper()
		var v waitDisplayBody
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
		return v
	}
	view := func(e sse) []byte {
		t.Helper()
		var m struct {
			View json.RawMessage `json:"view"`
		}
		if err := json.Unmarshal([]byte(e.data), &m); err != nil {
			t.Fatal(err)
		}
		return m.View
	}
	check := func(label, got, want string, wait ewt) {
		t.Helper()
		if got != want {
			t.Errorf("%s: wait_display = %q, want %q", label, got, want)
		}
		if wait.Status != ewtEstimate || wait.Minutes == nil || wait.MinMinutes == nil || wait.MaxMinutes == nil {
			t.Errorf("%s: ewt = %+v, want an estimate with its range", label, wait)
		}
	}

	if got := decode(joined.body); got.Queue.WaitDisplay != "range" {
		t.Errorf("join answer: wait_display = %q", got.Queue.WaitDisplay)
	}
	public, ticket := "/public/queues/"+row.Slug, "/tickets/"+guest.Token
	publicStream, ticketStream := s.open(public+"/stream"), s.open(ticket+"/stream")
	kind := live.TypeSnapshot
	for _, want := range []string{"range", "single", "range"} {
		if kind == live.TypeView {
			res := s.doAs(caller{user: s.host}, http.MethodPatch, fmt.Sprintf("/queues/%d", row.ID), uuid.NewString(), map[string]any{"wait_display": want})
			if res.status != http.StatusOK {
				t.Fatalf("patch status = %d, body %s", res.status, res.body)
			}
		}
		got := decode(s.do(http.MethodGet, public, "", nil).body)
		check("public", got.WaitDisplay, want, got.EWT)
		got = decode(view(publicStream.expect(kind)))
		check("public stream", got.WaitDisplay, want, got.EWT)
		got = decode(s.do(http.MethodGet, ticket, "", nil).body)
		check("ticket", got.Queue.WaitDisplay, want, got.Ticket.EWT)
		got = decode(view(ticketStream.expect(kind)))
		check("ticket stream", got.Queue.WaitDisplay, want, got.Ticket.EWT)
		mine := s.myTickets(user)
		if len(mine) != 1 {
			t.Fatalf("my tickets = %d", len(mine))
		}
		raw, err := json.Marshal(mine[0])
		if err != nil {
			t.Fatal(err)
		}
		got = decode(raw)
		check("my tickets", got.Queue.WaitDisplay, want, got.Ticket.EWT)
		got = decode(s.doAs(caller{user: s.host}, http.MethodGet, fmt.Sprintf("/queues/%d/dashboard", row.ID), "", nil).body)
		check("dashboard", got.Queue.WaitDisplay, want, got.EWT)
		kind = live.TypeView
	}
}
