package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/google/uuid"
)

func (e *memberEnv) pastCall(base time.Time, counterID int64, minutesAgo, joinedMinutesAgo float64) {
	e.t.Helper()
	e.exec(`
		WITH bumped AS (
			UPDATE queue SET version = version + 1, next_number = next_number + 1 WHERE id = $1 RETURNING version, number_epoch, next_number - 1 AS number
		), served AS (
			INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key, state, joined_at, called_at, ended_at)
			SELECT $1, number_epoch, number, 'Past', $5, number, 'served', $6::timestamptz - $4::float8 * interval '1 minute', $6::timestamptz - $3::float8 * interval '1 minute', $6::timestamptz
			FROM bumped
			RETURNING id
		)
		INSERT INTO queue_event (queue_id, version, type, actor_type, ticket_id, payload, at)
		SELECT $1, bumped.version, 'ticket_called', 'system', served.id,
			CASE WHEN $2::bigint = 0 THEN '{}'::jsonb ELSE jsonb_build_object('counter_id', $2::bigint) END,
			$6::timestamptz - $3::float8 * interval '1 minute'
		FROM bumped, served`,
		e.q.ID, counterID, minutesAgo, joinedMinutesAgo, hashToken(uuid.NewString()), base)
}

func (e *memberEnv) stopClock() time.Time {
	now := time.Now().UTC().Truncate(time.Second)
	e.svc.now = func() time.Time { return now }
	return now
}

func (e *memberEnv) checkWait(ahead int, want int32) {
	e.t.Helper()
	tokens := e.waiting(ahead + 1)
	last := e.view(tokens[ahead]).Ticket
	if num(last.PeopleAhead) != int32(ahead) || last.EWT.Status != ewtEstimate || num(last.EWT.Minutes) != want {
		e.t.Fatalf("ticket with %d ahead: ewt %s %d, want estimate %d", num(last.PeopleAhead), last.EWT.Status, num(last.EWT.Minutes), want)
	}
}

func TestWaitAfterQuietSpell(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	at := e.counterID(1)
	for _, ago := range []float64{60, 55, 50, 45, 40} {
		e.pastCall(base, at, ago, 90)
	}
	e.pastCall(base, at, 0, 0.01)
	e.checkWait(8, 45)
}

func TestWaitWithSlowService(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	at := e.counterID(1)
	for _, ago := range []float64{76, 51, 26, 1} {
		e.pastCall(base, at, ago, 200)
	}
	e.checkWait(3, 99)
	if d := e.dashboard(e.host); d.ServiceInterval != (serviceIntervalView{Seconds: 1500, Basis: basisHistory}) {
		t.Fatalf("service interval = %+v", d.ServiceInterval)
	}
}

func TestWaitAfterOpeningCounters(t *testing.T) {
	e := newOffCounterEnv(t, false)
	base := e.stopClock()
	at := e.onCounter(e.host, 1)
	for _, ago := range []float64{31, 25, 19, 13, 7, 1} {
		e.pastCall(base, at, ago, 200)
	}
	seconds := func(want int32) {
		t.Helper()
		if d := e.dashboard(e.host); d.ServiceInterval != (serviceIntervalView{Seconds: want, Basis: basisHistory}) {
			t.Fatalf("service interval = %+v, want %d seconds from history", d.ServiceInterval, want)
		}
	}
	seconds(360)
	e.withCounters(3)
	seconds(360)
	e.onCounter(e.manager, 2)
	seconds(180)
	e.onCounter(e.staff, 3)
	seconds(120)
	e.checkWait(12, 25)
}

func TestWaitOnDefaultWithFourCounters(t *testing.T) {
	e := newOffCounterEnv(t, false)
	e.withCounters(4)
	extra := e.member(e.q.ID, "staff")
	for i, user := range []uuid.UUID{e.host, e.manager, e.staff, extra} {
		e.onCounter(user, i+1)
	}
	e.checkWait(20, 25)
}

func TestWaitIgnoresCounterClosedInBetween(t *testing.T) {
	e := newOffCounterEnv(t, false)
	base := e.stopClock()
	e.withCounters(2)
	first, second := e.onCounter(e.host, 1), e.onCounter(e.staff, 2)
	for _, ago := range []float64{95, 90, 85, 80} {
		e.pastCall(base, first, ago, 300)
	}
	e.pastCall(base, second, 79, 300)
	e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/close", first)), uuid.NewString(), nil))
	e.exec(`UPDATE queue_event SET at = now() - interval '78 minutes' WHERE queue_id = $1 AND type = 'counter_closed'`, e.q.ID)
	e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/open", first)), uuid.NewString(), nil))
	e.pastCall(base, first, 1, 300)
	if d := e.dashboard(e.host); d.ServiceInterval != (serviceIntervalView{Seconds: 150, Basis: basisHistory}) {
		t.Fatalf("service interval = %+v, want 150 seconds from history", d.ServiceInterval)
	}
}

func TestPaceReadsCallsWithoutCounter(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	for _, ago := range []float64{40, 32, 24, 16} {
		e.pastCall(base, 0, ago, 200)
	}
	if d := e.dashboard(e.host); d.ServiceInterval != (serviceIntervalView{Seconds: 480, Basis: basisHistory}) {
		t.Fatalf("service interval = %+v, want 480 seconds from history", d.ServiceInterval)
	}
}

func TestNoWaitWithoutOpenCounter(t *testing.T) {
	e := newMemberEnv(t)
	setCounter := func(action string) {
		t.Helper()
		e.counterList(e.req(e.host, http.MethodPost, e.counterPath(fmt.Sprintf("/%d/%s", e.counterID(1), action)), uuid.NewString(), nil))
	}
	check := func(want string, got ewt, where string) {
		t.Helper()
		estimated := want == ewtEstimate
		if got.Status != want || (got.Minutes != nil) != estimated || (got.MinMinutes != nil) != estimated || (got.MaxMinutes != nil) != estimated {
			t.Fatalf("%s ewt = %s %d, want %s", where, got.Status, num(got.Minutes), want)
		}
	}
	streamed := func(token string) ewt {
		t.Helper()
		snap, err := e.svc.joinerSnapshot(context.Background(), e.q.ID)
		if err != nil {
			t.Fatal(err)
		}
		v, ok := snap.view(e.ticketID(token))
		if !ok {
			t.Fatal("ticket missing from the stream snapshot")
		}
		return v.Ticket.EWT
	}

	setCounter("close")
	check(ewtNext, e.public(e.q.Slug).EWT, "empty public")
	check(ewtNext, e.dashboard(e.host).EWT, "empty dashboard")

	joined := e.joined(e.q.Slug, "First")
	check(ewtNone, joined.Ticket.EWT, "join answer")
	tokens := append([]string{joined.Token}, e.waiting(3)...)
	check(ewtNone, e.public(e.q.Slug).EWT, "public")
	check(ewtNone, e.dashboard(e.host).EWT, "dashboard")
	for _, token := range []string{tokens[0], tokens[3]} {
		check(ewtNone, e.view(token).Ticket.EWT, "ticket")
		check(ewtNone, streamed(token), "ticket stream")
	}

	setCounter("open")
	check(ewtEstimate, e.public(e.q.Slug).EWT, "reopened public")
	check(ewtEstimate, e.dashboard(e.host).EWT, "reopened dashboard")
	check(ewtNext, e.view(tokens[0]).Ticket.EWT, "reopened front ticket")
	check(ewtEstimate, e.view(tokens[3]).Ticket.EWT, "reopened ticket")
	check(ewtEstimate, streamed(tokens[3]), "reopened ticket stream")
}

func TestWaitMovesWithoutAChange(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	at := e.counterID(1)
	for i := range 11 {
		e.pastCall(base, at, float64(50-5*i), 600)
	}
	tokens := e.waiting(6)
	e.exec(`UPDATE ticket SET joined_at = $2::timestamptz - interval '1 hour' WHERE queue_id = $1 AND state = 'waiting'`, e.q.ID, base)
	version := e.public(e.q.Slug).Version

	for _, step := range []struct {
		after                 time.Duration
		second, last, joining int32
	}{
		{0, 10, 30, 35},
		{3 * time.Minute, 7, 27, 32},
		{5 * time.Minute, 5, 25, 30},
		{time.Hour, 10, 50, 60},
	} {
		e.svc.now = func() time.Time { return base.Add(step.after) }
		snap, err := e.svc.joinerSnapshot(context.Background(), e.q.ID)
		if err != nil {
			t.Fatal(err)
		}
		streamed, _ := snap.view(e.ticketID(tokens[5]))
		pub, dash := e.public(e.q.Slug), e.dashboard(e.host)
		for _, c := range []struct {
			name string
			got  ewt
			want int32
		}{
			{"second ticket", e.view(tokens[1]).Ticket.EWT, step.second},
			{"last ticket", e.view(tokens[5]).Ticket.EWT, step.last},
			{"last ticket stream", streamed.Ticket.EWT, step.last},
			{"public", pub.EWT, step.joining},
			{"dashboard", dash.EWT, step.joining},
		} {
			if low, high := num(c.got.MinMinutes), num(c.got.MaxMinutes); low < 1 || low >= c.want || high <= c.want {
				t.Errorf("%s after %v: range %d to %d around %d", c.name, step.after, low, high, c.want)
			}
			if c.got.Status != ewtEstimate || num(c.got.Minutes) != c.want {
				t.Errorf("%s after %v: ewt %s %d, want estimate %d", c.name, step.after, c.got.Status, num(c.got.Minutes), c.want)
			}
		}
		if front := e.view(tokens[0]).Ticket.EWT; front.Status != ewtNext {
			t.Errorf("front ticket after %v: %+v", step.after, front)
		}
		if pub.Version != version || dash.ServiceInterval != (serviceIntervalView{Seconds: 300, Basis: basisHistory}) {
			t.Errorf("after %v: version %d, want %d; service interval %+v", step.after, pub.Version, version, dash.ServiceInterval)
		}
	}
}

func TestIdleTimeIsNotLate(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	at := e.counterID(1)
	for i := range 11 {
		e.pastCall(base, at, float64(90-5*i), 600)
	}
	e.checkWait(2, 10)
}

func TestRangeIsNullWithoutEstimate(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(2)
	for _, c := range []struct{ token, want string }{
		{tokens[0], `{"status":"next","minutes":null,"min_minutes":null,"max_minutes":null}`},
		{tokens[1], `{"status":"estimate","minutes":5,"min_minutes":2,"max_minutes":8}`},
	} {
		var body struct {
			Ticket struct {
				EWT json.RawMessage `json:"ewt"`
			} `json:"ticket"`
		}
		e.ticket(c.token).json(t, &body)
		if string(body.Ticket.EWT) != c.want {
			t.Errorf("ewt = %s, want %s", body.Ticket.EWT, c.want)
		}
	}
}

func TestDashboardTicketWaitMatchesTicketPage(t *testing.T) {
	e := newMemberEnv(t)
	base := e.stopClock()
	at := e.counterID(1)
	for i := range 11 {
		e.pastCall(base, at, float64(50-5*i), 600)
	}
	tokens := e.waiting(5)
	e.called(e.callNext(e.host))
	e.done(e.act(e.host, "start-serving", e.ticketID(tokens[0]), nil))
	e.called(e.callNext(e.host))
	e.exec(`UPDATE ticket SET joined_at = $2::timestamptz - interval '1 hour' WHERE queue_id = $1 AND state = 'waiting'`, e.q.ID, base)

	check := func(name string, want ...string) {
		t.Helper()
		dash := e.dashboard(e.host)
		streamed, err := e.svc.streamDashboardBase(context.Background(), e.q.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(dash.Tickets) != len(want) || len(streamed.full) != len(want) || len(streamed.masked) != len(want) {
			t.Fatalf("%s: %d tickets, %d streamed, want %d", name, len(dash.Tickets), len(streamed.full), len(want))
		}
		for i, tk := range dash.Tickets {
			page := e.view(tokens[i]).Ticket.EWT
			if tk.ID != e.ticketID(tokens[i]) || tk.EWT.Status != want[i] {
				t.Errorf("%s: ticket %d ewt %s, want %s", name, i, tk.EWT.Status, want[i])
			}
			for where, got := range map[string]ewt{"dashboard": tk.EWT, "full stream": streamed.full[i].EWT, "masked stream": streamed.masked[i].EWT} {
				if !reflect.DeepEqual(got, page) {
					t.Errorf("%s: ticket %d %s ewt %s %d, ticket page %s %d", name, i, where, got.Status, num(got.Minutes), page.Status, num(page.Minutes))
				}
			}
		}
	}

	check("just after a call", ewtNone, ewtNone, ewtNext, ewtEstimate, ewtEstimate)
	e.svc.now = func() time.Time { return base.Add(time.Hour) }
	check("an hour later", ewtNone, ewtNone, ewtNext, ewtEstimate, ewtEstimate)
	if second, third := num(e.dashboard(e.host).Tickets[3].EWT.Minutes), num(e.dashboard(e.host).Tickets[4].EWT.Minutes); second <= 5 || third != 2*second {
		t.Errorf("late waits = %d and %d, want more than 5 and twice that", second, third)
	}
	e.setState(e.q.ID, access.QueuePaused)
	check("paused", ewtNone, ewtNone, ewtPaused, ewtPaused, ewtPaused)
	e.setState(e.q.ID, access.QueueClosed)
	check("queue closed", ewtNone, ewtNone, ewtNext, ewtEstimate, ewtEstimate)
	e.setState(e.q.ID, access.QueueOpen)
	e.exec(`UPDATE counter SET state = 'closed' WHERE queue_id = $1`, e.q.ID)
	check("no open counter", ewtNone, ewtNone, ewtNone, ewtNone, ewtNone)
}
