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
		key     string
		body    string
	}{
		{TriggerJoined, jobParams{PeopleAhead: 0}, "joined.next", "Ticket #42: you're next."},
		{TriggerJoined, jobParams{PeopleAhead: 1, EWTMinutes: ptr[int32](5)}, "joined.one", "Ticket #42: 1 person ahead of you, about 5 min."},
		{TriggerJoined, jobParams{PeopleAhead: 3}, "joined.other", "Ticket #42: 3 people ahead of you."},
		{TriggerNearFront, jobParams{PeopleAhead: 0, Crossing: 1}, "near_front.next", "Ticket #42: you're next. Please head back."},
		{TriggerNearFront, jobParams{PeopleAhead: 1, Crossing: 1}, "near_front.one", "Ticket #42: 1 person ahead of you. Please head back."},
		{TriggerNearFront, jobParams{PeopleAhead: 2, Crossing: 2}, "near_front.other", "Ticket #42: 2 people ahead of you. Please head back."},
		{TriggerCalled, jobParams{}, "called", "Ticket #42, please come to the counter."},
		{TriggerQueueStatus, jobParams{QueueState: "paused"}, "queue_status.paused", "Ticket #42 keeps its place."},
		{TriggerQueueStatus, jobParams{QueueState: "open"}, "queue_status.open", "Ticket #42 is still in line."},
		{TriggerEnded, jobParams{EndState: "no_show"}, "ended.no_show", "Ticket #42 was skipped"},
		{TriggerEnded, jobParams{EndState: "removed"}, "ended.removed", "Ticket #42 is no longer in line."},
		{TriggerEnded, jobParams{EndState: "cancelled"}, "ended.cancelled", "Ticket #42 was cancelled because the queue closed."},
		{TriggerEnded, jobParams{EndState: "cancelled", QueueDeleted: true}, "ended.queue_deleted", "Ticket #42 was cancelled because the queue was removed."},
	}
	used := map[string]bool{}
	for _, c := range cases {
		if k := messageKey(c.trigger, c.params); k != c.key {
			t.Errorf("%s %+v: key %s, want %s", c.trigger, c.params, k, c.key)
		}
		used[c.key] = true
		m, err := render(c.trigger, c.params, "Rafi's Barber", 42, ticketfmt.Format{Digits: 1}, "")
		if err != nil {
			t.Fatalf("%s: %v", c.key, err)
		}
		if !strings.HasPrefix(m.Body, c.body) || !strings.Contains(m.Title, "Rafi's Barber") {
			t.Errorf("%s: %+v", c.key, m)
		}
		prefixed, err := render(c.trigger, c.params, "Rafi's Barber", 42, ticketfmt.Format{Prefix: "A", Digits: 3}, "")
		if err != nil {
			t.Fatalf("%s: %v", c.key, err)
		}
		if want := strings.Replace(c.body, "Ticket #42", "Ticket A042", 1); !strings.HasPrefix(prefixed.Body, want) || strings.Contains(prefixed.Body, "#") {
			t.Errorf("%s with prefix: %q, want prefix %q", c.key, prefixed.Body, want)
		}
		if m.RequireInteraction != (c.trigger == TriggerCalled) {
			t.Errorf("%s: require_interaction %v", c.key, m.RequireInteraction)
		}
	}
	for key := range catalogue {
		if !used[key] {
			t.Errorf("catalogue key %s is never used", key)
		}
	}
	if _, err := render(TriggerEnded, jobParams{EndState: "served"}, "Q", 1, ticketfmt.Format{Digits: 1}, ""); err == nil {
		t.Fatal("a message missing from the catalogue rendered")
	}
}

func TestCalledNamesTheCounter(t *testing.T) {
	m, err := render(TriggerCalled, jobParams{}, "Bank", 42, ticketfmt.Format{Prefix: "A", Digits: 3}, "Counter 2")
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
