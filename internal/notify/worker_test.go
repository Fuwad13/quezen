package notify

import (
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/jackc/pgx/v5/pgtype"
)

func ptr[T any](v T) *T {
	return &v
}

func TestRenderEveryTrigger(t *testing.T) {
	cases := []struct {
		trigger string
		params  jobParams
		message string
		title   string
		body    string
	}{
		{TriggerJoined, jobParams{PeopleAhead: 0, EWTMinutes: ptr[int32](5)}, "joined", "You're in line at Rafi's Barber", "Ticket #42: you're next."},
		{TriggerJoined, jobParams{PeopleAhead: 1, EWTMinutes: ptr[int32](5)}, "joined", "You're in line at Rafi's Barber", "Ticket #42: 1 person ahead of you, about 5 min."},
		{TriggerJoined, jobParams{PeopleAhead: 3, EWTMinutes: ptr[int32](0)}, "joined", "You're in line at Rafi's Barber", "Ticket #42: 3 people ahead of you."},
		{TriggerJoined, jobParams{PeopleAhead: 3}, "joined", "You're in line at Rafi's Barber", "Ticket #42: 3 people ahead of you."},
		{TriggerNearFront, jobParams{PeopleAhead: 0, Crossing: 1}, "near_front", "Almost your turn at Rafi's Barber", "Ticket #42: you're next. Please head back."},
		{TriggerNearFront, jobParams{PeopleAhead: 1, Crossing: 1}, "near_front", "Almost your turn at Rafi's Barber", "Ticket #42: 1 person ahead of you. Please head back."},
		{TriggerNearFront, jobParams{PeopleAhead: 2, Crossing: 2}, "near_front", "Almost your turn at Rafi's Barber", "Ticket #42: 2 people ahead of you. Please head back."},
		{TriggerCalled, jobParams{}, "called", "It's your turn at Rafi's Barber", "Ticket #42, please come to the counter."},
		{TriggerQueueStatus, jobParams{QueueState: "paused"}, "queue_paused", "Rafi's Barber is paused", "Ticket #42 keeps its place. We'll tell you when the line moves again."},
		{TriggerQueueStatus, jobParams{QueueState: "open"}, "queue_resumed", "Rafi's Barber is moving again", "Ticket #42 is still in line."},
		{TriggerEnded, jobParams{EndState: "no_show"}, "ticket_skipped", "You missed your turn at Rafi's Barber", "Ticket #42 was skipped because you weren't there when called."},
		{TriggerEnded, jobParams{EndState: "removed"}, "ticket_removed", "Your ticket at Rafi's Barber was removed", "Ticket #42 is no longer in line."},
		{TriggerEnded, jobParams{EndState: "cancelled"}, "queue_closed", "Rafi's Barber has closed", "Ticket #42 was cancelled because the queue closed."},
		{TriggerEnded, jobParams{EndState: "cancelled", QueueDeleted: true}, "queue_deleted", "Rafi's Barber is no longer available", "Ticket #42 was cancelled because the queue was removed."},
	}
	used := map[string]bool{}
	for _, c := range cases {
		message := messageOf(c.trigger, c.params)
		if message != c.message {
			t.Errorf("%s %+v: message %s, want %s", c.trigger, c.params, message, c.message)
		}
		used[c.message] = true
		m, err := render(message, nil, dataOf(c.params, "Rafi's Barber", 42, ticketfmt.Format{Digits: 1}, ""))
		if err != nil {
			t.Fatalf("%s: %v", c.message, err)
		}
		if m.Title != c.title || m.Body != c.body {
			t.Errorf("%s: %+v", c.message, m)
		}
		prefixed, err := render(message, nil, dataOf(c.params, "Rafi's Barber", 42, ticketfmt.Format{Prefix: "A", Digits: 3}, ""))
		if err != nil {
			t.Fatalf("%s: %v", c.message, err)
		}
		if want := strings.Replace(c.body, "Ticket #42", "Ticket A042", 1); prefixed.Body != want {
			t.Errorf("%s with prefix: %q, want %q", c.message, prefixed.Body, want)
		}
		if m.RequireInteraction != (c.trigger == TriggerCalled) {
			t.Errorf("%s: require_interaction %v", c.message, m.RequireInteraction)
		}
	}
	for _, spec := range Catalogue() {
		if !used[spec.Message] {
			t.Errorf("message %s is never used", spec.Message)
		}
	}
	for _, p := range []jobParams{{EndState: "served"}, {}} {
		if _, err := render(messageOf(TriggerEnded, p), nil, messageData{}); err == nil {
			t.Fatalf("%+v rendered a message missing from the catalogue", p)
		}
	}
}

func TestRenderFillsACustomTextOnce(t *testing.T) {
	custom := &Text{Title: "{ticket}: go to {counter}", Body: "{queue}, {ticket} {{.Queue}} {place}"}
	m, err := render(messageCalled, custom, messageData{queue: "Say {ticket} {place}", ticket: "A7", counter: "{queue}", place: "you're next"})
	if err != nil {
		t.Fatal(err)
	}
	if m.Title != "A7: go to {queue}" || m.Body != "Say {ticket} {place}, A7 {{.Queue}} you're next" || !m.RequireInteraction {
		t.Fatalf("message = %+v", m)
	}
}

func TestCalledNamesTheCounter(t *testing.T) {
	m, err := render(messageCalled, nil, dataOf(jobParams{}, "Bank", 42, ticketfmt.Format{Prefix: "A", Digits: 3}, "Counter 2"))
	if err != nil || m.Body != "Ticket A042, please come to Counter 2." {
		t.Fatalf("body = %q, err %v", m.Body, err)
	}
	for _, row := range []repo.GetSendTargetRow{
		{CounterCount: 1, CounterName: pgtype.Text{String: "Counter 1", Valid: true}},
		{CounterCount: 2},
	} {
		if got := counterName(row); got != "" {
			t.Errorf("counterName(%+v) = %q", row, got)
		}
	}
	if got := counterName(repo.GetSendTargetRow{CounterCount: 2, CounterName: pgtype.Text{String: "Window B", Valid: true}}); got != "Window B" {
		t.Errorf("counterName = %q", got)
	}
}

func TestCurrent(t *testing.T) {
	base := repo.GetSendTargetRow{State: "waiting", NotificationsOn: true, ChannelOn: true, QueueState: access.QueueOpen, NearFrontCrossings: 1}
	with := func(f func(*repo.GetSendTargetRow)) repo.GetSendTargetRow {
		r := base
		f(&r)
		return r
	}
	cases := []struct {
		name    string
		trigger string
		params  jobParams
		target  repo.GetSendTargetRow
		want    bool
	}{
		{"joined waiting", TriggerJoined, jobParams{}, base, true},
		{"joined called", TriggerJoined, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.State = "called" }), false},
		{"notifications off", TriggerJoined, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.NotificationsOn = false }), false},
		{"channel off", TriggerJoined, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.ChannelOn = false }), false},
		{"queue deleted", TriggerJoined, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.QueueDeleted = true }), false},
		{"near front same crossing", TriggerNearFront, jobParams{Crossing: 1}, base, true},
		{"near front re-armed", TriggerNearFront, jobParams{Crossing: 1}, with(func(r *repo.GetSendTargetRow) { r.NearFrontArmed = true }), false},
		{"near front later crossing", TriggerNearFront, jobParams{Crossing: 1}, with(func(r *repo.GetSendTargetRow) { r.NearFrontCrossings = 2 }), false},
		{"near front called", TriggerNearFront, jobParams{Crossing: 1}, with(func(r *repo.GetSendTargetRow) { r.State = "called" }), false},
		{"called", TriggerCalled, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.State = "called" }), true},
		{"called but served", TriggerCalled, jobParams{}, with(func(r *repo.GetSendTargetRow) { r.State = "served" }), false},
		{"queue status same", TriggerQueueStatus, jobParams{QueueState: "open"}, base, true},
		{"queue status changed", TriggerQueueStatus, jobParams{QueueState: "paused"}, base, false},
		{"queue status ticket called", TriggerQueueStatus, jobParams{QueueState: "open"}, with(func(r *repo.GetSendTargetRow) { r.State = "called" }), false},
		{"ended same", TriggerEnded, jobParams{EndState: "no_show"}, with(func(r *repo.GetSendTargetRow) { r.State = "no_show" }), true},
		{"ended undone", TriggerEnded, jobParams{EndState: "no_show"}, base, false},
		{"ended deleted queue", TriggerEnded, jobParams{EndState: "cancelled", QueueDeleted: true}, with(func(r *repo.GetSendTargetRow) { r.State = "cancelled"; r.QueueDeleted = true }), true},
		{"ended then queue deleted", TriggerEnded, jobParams{EndState: "no_show"}, with(func(r *repo.GetSendTargetRow) { r.State = "no_show"; r.QueueDeleted = true }), false},
		{"unknown trigger", "other", jobParams{}, base, false},
	}
	for _, c := range cases {
		if got := current(c.trigger, c.params, c.target); got != c.want {
			t.Errorf("%s: current = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestTicketRef(t *testing.T) {
	hash := make([]byte, 32)
	for i := range hash {
		hash[i] = byte(i)
	}
	if got := ticketRef(hash); got != "AAECAwQFBgcICQoLDA0ODw" {
		t.Fatalf("ref = %s", got)
	}
}
