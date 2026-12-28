package ticket

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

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

func (e *memberEnv) checkWait(ahead int, want int32) {
	e.t.Helper()
	tokens := e.waiting(ahead + 1)
	last := e.view(tokens[ahead]).Ticket
	if num(last.PeopleAhead) != int32(ahead) || last.EWT.Status != ewtEstimate || num(last.EWT.Minutes) != want {
		e.t.Fatalf("ticket with %d ahead: ewt %s %d, want estimate %d", num(last.PeopleAhead), last.EWT.Status, num(last.EWT.Minutes), want)
	}
}

func TestWaitAfterQuietSpell(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	e := newMemberEnv(t)
	at := e.counterID(1)
	for _, ago := range []float64{60, 55, 50, 45, 40} {
		e.pastCall(base, at, ago, 90)
	}
	e.pastCall(base, at, 0.01, 0.02)
	e.checkWait(8, 40)
}

func TestWaitWithSlowService(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	e := newMemberEnv(t)
	at := e.counterID(1)
	for _, ago := range []float64{76, 51, 26, 1} {
		e.pastCall(base, at, ago, 200)
	}
	e.checkWait(3, 75)
	if d := e.dashboard(e.host); d.ServiceInterval != (serviceIntervalView{Seconds: 1500, Basis: basisHistory}) {
		t.Fatalf("service interval = %+v", d.ServiceInterval)
	}
}

func TestWaitAfterOpeningCounters(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	e := newOffCounterEnv(t, false)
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
	e.checkWait(12, 24)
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
	base := time.Now().UTC().Truncate(time.Second)
	e := newOffCounterEnv(t, false)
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
	base := time.Now().UTC().Truncate(time.Second)
	e := newMemberEnv(t)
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
		if got.Status != want || (got.Minutes != nil) != (want == ewtEstimate) {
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
