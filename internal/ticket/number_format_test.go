package ticket

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/google/uuid"
)

func TestNumberFormatOnEveryView(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	want := ticketfmt.Format{Prefix: "", Digits: 1}
	check := func(view string, got ticketfmt.Format) {
		t.Helper()
		if got != want {
			t.Errorf("%s number_format = %+v, want %+v", view, got, want)
		}
	}
	check("public before", s.public(row.Slug).NumberFormat)

	res := s.doAs(caller{user: s.host}, http.MethodPatch, fmt.Sprintf("/queues/%d", row.ID), uuid.NewString(), map[string]any{"number_format": map[string]any{"prefix": "a", "digits": 3}})
	if res.status != http.StatusOK {
		t.Fatalf("patch status = %d, body %s", res.status, res.body)
	}
	want = ticketfmt.Format{Prefix: "A", Digits: 3}

	guest := s.joined(row.Slug, "Ana")
	check("join answer", guest.Queue.NumberFormat)
	if guest.Ticket.Number != 1 {
		t.Errorf("ticket number = %d, want the integer 1", guest.Ticket.Number)
	}
	check("public", s.public(row.Slug).NumberFormat)
	check("joiner ticket", s.view(guest.Token).Queue.NumberFormat)
	check("dashboard", s.getDashboard(s.host, row.ID).Queue.NumberFormat)

	u := s.user("Bea")
	mine := s.joinedAs(u, row.Slug)
	check("signed-in join answer", mine.Queue.NumberFormat)
	check("my ticket", s.getMine(u, mine.Ticket.Ref).Queue.NumberFormat)
	list := s.myTickets(u)
	if len(list) != 1 {
		t.Fatalf("my tickets = %d", len(list))
	}
	check("my tickets", list[0].Queue.NumberFormat)

	body := string(s.do(http.MethodGet, "/public/queues/"+row.Slug, "", nil).body)
	for _, field := range []string{`"number_format":{"prefix":"A","digits":3}`, `"front_numbers":[1,2]`, `"next_number":3`} {
		if !strings.Contains(body, field) {
			t.Errorf("public view %s lacks %s", body, field)
		}
	}
}

func TestWorkerShowsTheQueueNumberFormat(t *testing.T) {
	e := newMemberEnvWith(t, true)
	e.exec(`UPDATE queue SET next_number = 42, number_prefix = 'A', number_digits = 3 WHERE id = $1`, e.q.ID)
	first := e.waiting(1)[0]
	e.subscribe(first, 1)
	w, ch := newFakeWorker(e, nil)
	e.runWorker(w)

	e.exec(`UPDATE queue SET number_prefix = '', number_digits = 1 WHERE id = $1`, e.q.ID)
	second := e.waiting(1)[0]
	e.subscribe(second, 2)
	e.runWorker(w)

	want := map[int64]string{
		e.ticketID(first):  "Ticket A042: you're next.",
		e.ticketID(second): "Ticket #43: 1 person ahead of you",
	}
	if len(ch.sent) != 2 {
		t.Fatalf("sent = %d, want 2", len(ch.sent))
	}
	for _, d := range ch.sent {
		if !strings.HasPrefix(d.Message.Body, want[d.TicketID]) {
			t.Errorf("ticket %d body = %q, want prefix %q", d.TicketID, d.Message.Body, want[d.TicketID])
		}
	}
}
