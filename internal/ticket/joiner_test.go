package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

func (e *env) ticket(token string) result {
	return e.do(http.MethodGet, "/tickets/"+token, "", nil)
}

func (e *env) leave(token string) result {
	return e.do(http.MethodPost, "/tickets/"+token+"/leave", "", nil)
}

func (e *env) view(token string) joinerTicket {
	e.t.Helper()
	res := e.ticket(token)
	if res.status != http.StatusOK {
		e.t.Fatalf("ticket status = %d, body %s", res.status, res.body)
	}
	var out joinerTicket
	res.json(e.t, &out)
	return out
}

func (e *env) left(token string) joinerTicket {
	e.t.Helper()
	res := e.leave(token)
	if res.status != http.StatusOK {
		e.t.Fatalf("leave status = %d, body %s", res.status, res.body)
	}
	var out joinerTicket
	res.json(e.t, &out)
	return out
}

func (e *env) setTicket(token, state string) {
	e.t.Helper()
	var err error
	switch state {
	case stateWaiting:
		_, err = e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'waiting', called_at = NULL, ended_at = NULL WHERE token_hash = $1`, hashToken(token))
	case stateCalled:
		_, err = e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'called', called_at = now(), counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE token_hash = $1`, hashToken(token))
	case stateServing:
		_, err = e.pool.Exec(context.Background(), `UPDATE ticket SET state = 'serving', called_at = now() - interval '2 minutes', service_started_at = now() - interval '1 minute', counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE token_hash = $1`, hashToken(token))
	default:
		_, err = e.pool.Exec(context.Background(), `UPDATE ticket SET state = $2, ended_at = now() WHERE token_hash = $1`, hashToken(token), state)
	}
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) queueVersion(id int64) int64 {
	e.t.Helper()
	return int64(e.count(`SELECT version FROM queue WHERE id = $1`, id))
}

func (e *env) leftEvents(queueID int64) int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND type = 'ticket_left'`, queueID)
}

func TestJoinerTicketPositions(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	tokens := []string{e.joined(q.Slug, "A").Token, e.joined(q.Slug, "B").Token, e.joined(q.Slug, "C").Token}

	for i, token := range tokens {
		got := e.view(token)
		tk := got.Ticket
		if minutes(tk.Position) != int32(i+1) || minutes(tk.PeopleAhead) != int32(i) || tk.Number != int32(i+1) ||
			tk.State != stateWaiting || tk.Ref != ticketRef(hashToken(token)) || tk.CalledAt != nil || tk.EndedAt != nil {
			t.Errorf("ticket %d = %+v", i, tk)
		}
		wantEWT := ewtEstimate
		if i == 0 {
			wantEWT = ewtNext
		}
		if tk.EWT.Status != wantEWT || (i > 0 && minutes(tk.EWT.Minutes) != int32(5*i)) {
			t.Errorf("ticket %d ewt = %+v (minutes %d)", i, tk.EWT, minutes(tk.EWT.Minutes))
		}
		if got.Version != 4 || got.Queue.Slug != q.Slug || got.Queue.Name != "Counter" || got.Queue.State != access.QueueOpen ||
			got.Queue.Channels.WebPush || got.Queue.Channels.SMS {
			t.Errorf("view %d = %+v", i, got)
		}
		if time.Since(got.ServerTime) > time.Minute || got.ServerTime.Location() != time.UTC {
			t.Errorf("server_time = %v", got.ServerTime)
		}
	}
	if v := e.queueVersion(q.ID); v != 4 {
		t.Errorf("reading changed the version to %d", v)
	}
}

func TestJoinerTicketCalledAndEnded(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	called, next, served := e.joined(q.Slug, "A").Token, e.joined(q.Slug, "B").Token, e.joined(q.Slug, "C").Token
	e.setTicket(called, stateCalled)
	e.setTicket(served, "served")

	c := e.view(called).Ticket
	if c.State != stateCalled || c.Position != nil || minutes(c.PeopleAhead) != 0 || c.EWT.Status != ewtNone ||
		c.EWT.Minutes != nil || c.CalledAt == nil || c.EndedAt != nil {
		t.Errorf("called ticket = %+v", c)
	}
	n := e.view(next).Ticket
	if minutes(n.Position) != 1 || minutes(n.PeopleAhead) != 0 || n.EWT.Status != ewtNext {
		t.Errorf("ticket behind the called one = %+v", n)
	}
	s := e.view(served).Ticket
	if s.State != "served" || s.Position != nil || s.PeopleAhead != nil || s.EWT.Status != ewtNone ||
		s.EndedAt == nil || s.EndedAt.Location() != time.UTC {
		t.Errorf("ended ticket = %+v", s)
	}
}

func TestJoinerTicketWhilePaused(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	first, second := e.joined(q.Slug, "A").Token, e.joined(q.Slug, "B").Token
	e.setState(q.ID, access.QueuePaused)

	for _, token := range []string{first, second} {
		got := e.view(token)
		if got.Ticket.EWT.Status != ewtPaused || got.Ticket.EWT.Minutes != nil || got.Queue.State != access.QueuePaused {
			t.Errorf("paused view = %+v", got)
		}
	}
}

func TestJoinerTicketNotFound(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	key := uuid.New()
	res := e.join(q.Slug, key.String(), map[string]any{"display_name": "Rahim"})
	if res.status != http.StatusCreated {
		t.Fatalf("join status = %d", res.status)
	}
	other := make([]byte, 32)
	other[0] = 1
	tokens := map[string]string{
		"short":        strings.Repeat("A", tokenLen-1),
		"long":         strings.Repeat("A", tokenLen+1),
		"not base62":   strings.Repeat("A", tokenLen-1) + "-",
		"unknown":      deriveToken(testSecret(), q.ID+1000, key),
		"other secret": deriveToken(other, q.ID, key),
	}
	for name, token := range tokens {
		for _, res := range []result{e.ticket(token), e.leave(token)} {
			if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
				t.Errorf("%s: status %d body %s", name, res.status, res.body)
			}
		}
	}
	if n := e.leftEvents(q.ID); n != 0 {
		t.Errorf("left events = %d", n)
	}
}

func TestValidToken(t *testing.T) {
	tests := []struct {
		token string
		want  bool
	}{
		{"", false},
		{strings.Repeat("a", tokenLen-1), false},
		{strings.Repeat("a", tokenLen), true},
		{strings.Repeat("a", tokenLen+1), false},
		{strings.Repeat("a", tokenLen-1) + "_", false},
		{strings.Repeat("a", tokenLen-2) + "é", false},
		{"0123456789ABCDEFGHIJxz", true},
	}
	for _, tt := range tests {
		if got := validToken(tt.token); got != tt.want {
			t.Errorf("validToken(%q) = %v, want %v", tt.token, got, tt.want)
		}
	}
}

func TestJoinerTicketQueueDeleted(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	ctx := context.Background()
	db := repo.New(e.pool)
	if _, err := db.CancelActiveTickets(ctx, q.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SoftDeleteQueue(ctx, q.ID); err != nil {
		t.Fatal(err)
	}
	version := e.queueVersion(q.ID)

	for _, res := range []result{e.ticket(token), e.leave(token)} {
		if res.status != http.StatusGone || res.problem(t).Code != "queue_deleted" {
			t.Errorf("status %d body %s", res.status, res.body)
		}
	}
	if v := e.queueVersion(q.ID); v != version || e.leftEvents(q.ID) != 0 {
		t.Errorf("version %d events %d after leave on a deleted queue", v, e.leftEvents(q.ID))
	}
}

type leftEvent struct {
	version   int64
	actorType string
	ticketID  int64
	payload   map[string]any
}

func (e *env) onlyLeftEvent(queueID int64) leftEvent {
	e.t.Helper()
	var ev leftEvent
	var raw []byte
	if err := e.pool.QueryRow(context.Background(), `
SELECT version, actor_type, ticket_id, payload FROM queue_event
WHERE queue_id = $1 AND type = 'ticket_left'`, queueID).Scan(&ev.version, &ev.actorType, &ev.ticketID, &raw); err != nil {
		e.t.Fatalf("one ticket_left event: %v", err)
	}
	if err := json.Unmarshal(raw, &ev.payload); err != nil {
		e.t.Fatal(err)
	}
	return ev
}

func (e *env) ticketID(token string) int64 {
	e.t.Helper()
	return int64(e.count(`SELECT id FROM ticket WHERE token_hash = $1`, hashToken(token)))
}

func TestLeaveFromWaiting(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	first, second, third := e.joined(q.Slug, "A").Token, e.joined(q.Slug, "B").Token, e.joined(q.Slug, "C").Token
	var orderKey int64
	if err := e.pool.QueryRow(context.Background(), `SELECT order_key FROM ticket WHERE token_hash = $1`, hashToken(first)).Scan(&orderKey); err != nil {
		t.Fatal(err)
	}

	got := e.left(first)
	tk := got.Ticket
	if got.Version != 5 || tk.State != stateLeft || tk.EndedAt == nil || tk.Position != nil || tk.PeopleAhead != nil ||
		tk.EWT.Status != ewtNone || tk.Number != 1 {
		t.Errorf("leave = %+v", got)
	}
	if v := e.queueVersion(q.ID); v != 5 {
		t.Errorf("queue version = %d, want 5", v)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1 AND version = 5`, q.ID); n != 1 {
		t.Errorf("events at version 5 = %d", n)
	}
	ev := e.onlyLeftEvent(q.ID)
	before, _ := ev.payload["before"].(map[string]any)
	if ev.version != 5 || ev.actorType != "joiner" || ev.ticketID != e.ticketID(first) || ev.payload["number"] != float64(1) ||
		before["state"] != stateWaiting || before["order_key"] != float64(orderKey) || before["called_at"] != nil {
		t.Errorf("event = %+v", ev)
	}
	if b := e.view(second).Ticket; minutes(b.Position) != 1 || minutes(b.PeopleAhead) != 0 || b.EWT.Status != ewtNext {
		t.Errorf("second after leave = %+v", b)
	}
	if c := e.view(third).Ticket; minutes(c.Position) != 2 {
		t.Errorf("third after leave = %+v", c)
	}
	if v := e.view(first); v.Ticket.State != stateLeft || v.Version != 5 {
		t.Errorf("left ticket read back = %+v", v)
	}
}

func TestLeaveFromCalled(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	e.setTicket(token, stateCalled)

	got := e.left(token)
	if got.Ticket.State != stateLeft || got.Ticket.CalledAt == nil || got.Ticket.EndedAt == nil || got.Version != 3 {
		t.Errorf("leave = %+v", got)
	}
	ev := e.onlyLeftEvent(q.ID)
	before, _ := ev.payload["before"].(map[string]any)
	if before["state"] != stateCalled || before["called_at"] == nil {
		t.Errorf("before = %+v", before)
	}
}

func TestLeaveTwiceWritesOnce(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token

	a := e.left(token)
	b := e.left(token)
	if a.Version != 3 || b.Version != 3 || a.Ticket.State != stateLeft || b.Ticket.State != stateLeft ||
		a.Ticket.EndedAt == nil || b.Ticket.EndedAt == nil || !a.Ticket.EndedAt.Equal(*b.Ticket.EndedAt) {
		t.Errorf("first %+v second %+v", a, b)
	}
	if v, n := e.queueVersion(q.ID), e.leftEvents(q.ID); v != 3 || n != 1 {
		t.Errorf("version %d events %d, want 3 and 1", v, n)
	}
}

func TestParallelLeavesWriteOnce(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token

	const n = 10
	statuses := make([]int, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			statuses[i] = e.leave(token).status
		})
	}
	wg.Wait()
	for i, s := range statuses {
		if s != http.StatusOK {
			t.Errorf("leave %d status = %d", i, s)
		}
	}
	if v, events := e.queueVersion(q.ID), e.leftEvents(q.ID); v != 3 || events != 1 {
		t.Errorf("version %d events %d, want 3 and 1", v, events)
	}
}

func TestLeaveFinishedTicketConflicts(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	for _, state := range []string{"served", "no_show", "removed", "cancelled"} {
		token := e.joined(q.Slug, "A").Token
		e.setTicket(token, state)
		version := e.queueVersion(q.ID)

		res := e.leave(token)
		if res.status != http.StatusConflict {
			t.Fatalf("%s: status %d body %s", state, res.status, res.body)
		}
		if p := res.problem(t); p.Code != "invalid_transition" || p.CurrentState != state {
			t.Errorf("%s: problem %+v", state, p)
		}
		if v := e.queueVersion(q.ID); v != version {
			t.Errorf("%s: version moved to %d", state, v)
		}
	}
	if n := e.leftEvents(q.ID); n != 0 {
		t.Errorf("left events = %d", n)
	}
}

func TestLeaveInEveryQueueState(t *testing.T) {
	e := newEnv(t)
	for _, state := range []access.QueueState{access.QueueOpen, access.QueuePaused, access.QueueClosed} {
		q := e.queue(0)
		token := e.joined(q.Slug, "A").Token
		e.setState(q.ID, state)
		if got := e.left(token); got.Ticket.State != stateLeft || got.Queue.State != state {
			t.Errorf("%s: leave = %+v", state, got)
		}
	}
}

func TestLeaveBusyQueueAnswersQueueBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 2s lock timeout")
	}
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
		t.Fatal(err)
	}

	res := e.leave(token)
	if res.status != http.StatusServiceUnavailable || res.header.Get("Retry-After") != "1" || res.problem(t).Code != "queue_busy" {
		t.Fatalf("status %d retry-after %q body %s", res.status, res.header.Get("Retry-After"), res.body)
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE token_hash = $1 AND state = 'waiting'`, hashToken(token)); n != 1 {
		t.Errorf("ticket changed while the queue was busy")
	}
}

func TestLeaveWaitsForQueueLockBeforeTicket(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM queue WHERE id = $1 FOR UPDATE`, q.ID); err != nil {
		t.Fatal(err)
	}

	done := make(chan result, 1)
	go func() { done <- e.leave(token) }()
	time.Sleep(300 * time.Millisecond)
	if _, err := tx.Exec(ctx, `
UPDATE ticket SET state = 'called', called_at = now(), counter_id = (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) WHERE token_hash = $1`, hashToken(token)); err != nil {
		t.Fatalf("member call after locking the queue: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE queue SET version = version + 1 WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	res := <-done
	if res.status != http.StatusOK {
		t.Fatalf("leave status %d body %s", res.status, res.body)
	}
	ev := e.onlyLeftEvent(q.ID)
	before, _ := ev.payload["before"].(map[string]any)
	if before["state"] != stateCalled || ev.version != 4 {
		t.Errorf("event = %+v, want leave after the call at version 4", ev)
	}
}

func TestTicketTokenNeverLogged(t *testing.T) {
	e := newEnv(t)
	q := e.queue(0)
	token := e.joined(q.Slug, "A").Token
	e.logs.TakeAll()

	e.view(token)
	e.left(token)
	e.left(token)
	e.do(http.MethodGet, "/tickets/"+token+"/x", "", nil)
	served := e.joined(q.Slug, "B").Token
	e.setTicket(served, "served")
	e.leave(served)

	entries := e.logs.All()
	if len(entries) < 5 {
		t.Fatalf("log entries = %d", len(entries))
	}
	for _, entry := range entries {
		line := entry.Message + fmt.Sprint(entry.ContextMap())
		if strings.Contains(line, token) || strings.Contains(line, served) {
			t.Errorf("log entry holds a token: %s", line)
		}
	}
	paths := map[string]bool{}
	for _, entry := range entries {
		if p, ok := entry.ContextMap()["path"].(string); ok {
			paths[p] = true
		}
	}
	for _, want := range []string{"/api/v1/tickets/{ticketToken}", "/api/v1/tickets/{ticketToken}/leave", "/api/v1/tickets/{redacted}"} {
		if !paths[want] {
			t.Errorf("no log line with path %s; got %v", want, paths)
		}
	}
	for _, tok := range []string{token, served} {
		if n := e.count(`SELECT count(*) FROM queue_event WHERE payload::text LIKE '%' || $1 || '%'`, tok); n != 0 {
			t.Errorf("events holding a token = %d", n)
		}
		if n := e.count(`SELECT count(*) FROM idempotency_record WHERE response_body::text LIKE '%' || $1 || '%'`, tok); n != 0 {
			t.Errorf("records holding a token = %d", n)
		}
	}
}
