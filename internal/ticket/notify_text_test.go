package ticket

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/channel"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func (e *memberEnv) text(method string, queueID int64, message, body string) {
	e.t.Helper()
	r := chi.NewRouter()
	channel.NewHandler(channel.NewService(postgresql.NewStore(e.pool), true), fakeAuth(e.pool, true), httpx.NewValidator(), zap.NewNop().Sugar()).Routes(r)
	req := httptest.NewRequest(method, fmt.Sprintf("/queues/%d/notification-texts/%s", queueID, message), strings.NewReader(body))
	req.Header.Set(testUserHeader, e.host.String())
	req.Header.Set("Idempotency-Key", uuid.NewString())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("%s %s = %d %s", method, message, rec.Code, rec.Body)
	}
}

func (c *fakeChannel) last(t *testing.T) notify.Message {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.sent) == 0 {
		t.Fatal("nothing was sent")
	}
	return c.sent[len(c.sent)-1].Message
}

func TestWorkerSendsTheQueuesOwnText(t *testing.T) {
	e := newMemberEnvWith(t, true)
	w, ch := newFakeWorker(e, nil)
	tokens := e.waiting(3)
	e.text(http.MethodPut, e.q.ID, "called", `{"title":"Table ready","body":"{ticket}: come to {counter} at {queue}"}`)
	e.text(http.MethodPut, e.q.ID, "joined", `{"title":"Hi","body":"{ticket}, {place}"}`)
	want := func(title, body string) {
		t.Helper()
		if n := e.runWorker(w); n != 1 {
			t.Fatalf("jobs run = %d, want 1", n)
		}
		if m := ch.last(t); m.Title != title || m.Body != body {
			t.Fatalf("message = %+v, want %q / %q", m, title, body)
		}
	}
	e.exec(`UPDATE ticket SET near_front_armed = false WHERE queue_id = $1`, e.q.ID)

	e.subscribe(tokens[2], 1)
	e.runWorker(w)
	if m := ch.last(t); m.Title != "Hi" || !strings.HasPrefix(m.Body, "#3, 2 people ahead of you, about ") {
		t.Fatalf("joined = %+v", m)
	}
	id := e.ticketID(tokens[2])
	e.called(e.call(e.staff, id))
	want("Table ready", "#3: come to the counter at "+e.q.Name)

	e.subscribe(tokens[1], 2)
	e.runWorker(w)
	e.called(e.call(e.staff, e.ticketID(tokens[1])))
	e.text(http.MethodDelete, e.q.ID, "called", "")
	want("It's your turn at "+e.q.Name, "Ticket #2, please come to the counter.")
}

func TestWorkerKeepsTextsOfQueuesApart(t *testing.T) {
	e := newMemberEnvWith(t, true)
	w, ch := newFakeWorker(e, nil)
	other := e.queue(0)
	e.exec(`INSERT INTO notification_text (queue_id, message, title, body) VALUES ($1, 'joined', 'Other', 'Other')`, other.ID)
	e.exec(`INSERT INTO notification_text (queue_id, message, title, body) VALUES ($1, 'called', 'Called', 'Called')`, e.q.ID)
	e.subscribe(e.waiting(1)[0], 1)
	e.runWorker(w)
	if m := ch.last(t); m.Title != "You're in line at "+e.q.Name || m.Body != "Ticket #1: you're next." {
		t.Fatalf("message = %+v", m)
	}
}

func TestWorkerUsesTheQueuesOwnTextWhenItIsDeleted(t *testing.T) {
	e := newMemberEnvWith(t, true)
	w, ch := newFakeWorker(e, nil)
	e.subscribe(e.waiting(1)[0], 1)
	e.runWorker(w)
	e.text(http.MethodPut, e.q.ID, "queue_deleted", `{"title":"Bye","body":"{queue} is gone, {ticket}"}`)
	if res := e.as(e.host, http.MethodDelete, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString()); res.status != http.StatusNoContent {
		t.Fatalf("delete = %d %s", res.status, res.body)
	}
	e.runWorker(w)
	if m := ch.last(t); m.Title != "Bye" || m.Body != e.q.Name+" is gone, #1" {
		t.Fatalf("message = %+v", m)
	}
}

func TestLongestTextFitsAPush(t *testing.T) {
	e := newMemberEnvWith(t, true)
	push := newTestPushService(t)
	w := notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), notify.NewWebPush(postgresql.NewStore(e.pool), push.config(), push.srv.Client()))
	wide := func(n int) string { return strings.Repeat("<", n) }
	fill := func(limit int) string {
		const placeholders = "{queue}{ticket}{counter}"
		return placeholders + wide(limit-len(placeholders))
	}
	e.exec(`UPDATE queue SET name = $2, number_prefix = 'ABC', number_digits = 5 WHERE id = $1`, e.q.ID, wide(80))
	e.withCounters(2)
	e.exec(`UPDATE counter SET name = $2 WHERE queue_id = $1`, e.q.ID, wide(24))
	tokens := e.waiting(1)
	push.subscribe(e, tokens[0], "/send/a")
	e.runWorker(w)
	e.text(http.MethodPut, e.q.ID, "called", fmt.Sprintf(`{"title":%q,"body":%q}`, fill(80), fill(200)))
	e.called(e.call(e.staff, e.ticketID(tokens[0])))
	e.runWorker(w)
	got := push.received()
	if len(got) != 2 {
		t.Fatalf("pushes = %d, want 2; job %+v", len(got), e.workerJob(e.ticketID(tokens[0]), notify.TriggerCalled))
	}
	if want := wide(80) + "ABC00001" + wide(24) + wide(200-24); got[1].payload["body"] != want {
		t.Fatalf("body = %v", got[1].payload["body"])
	}
}
