package ticket

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type fakeChannel struct {
	mu       sync.Mutex
	outcomes map[int64][]string
	sent     []notify.Delivery
	onSend   func(notify.Delivery)
}

func (c *fakeChannel) Name() string {
	return notify.ChannelWebPush
}

func (c *fakeChannel) Send(_ context.Context, d notify.Delivery) (notify.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, d)
	if c.onSend != nil {
		c.onSend(d)
	}
	outcome := notify.OutcomeDelivered
	if list := c.outcomes[d.TicketID]; len(list) > 0 {
		outcome, c.outcomes[d.TicketID] = list[0], list[1:]
	}
	res := notify.Result{Outcome: outcome, ProviderStatus: http.StatusCreated}
	if outcome != notify.OutcomeDelivered {
		res = notify.Result{Outcome: outcome, ErrorCode: "push_service_unavailable", ProviderStatus: http.StatusServiceUnavailable}
	}
	return res, nil
}

func (c *fakeChannel) sends(ticketID int64, trigger string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, d := range c.sent {
		if d.TicketID == ticketID && d.Trigger == trigger {
			n++
		}
	}
	return n
}

func (c *fakeChannel) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.sent)
}

func (e *memberEnv) runWorker(w *notify.Worker) int {
	e.t.Helper()
	n, err := w.RunDue(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *memberEnv) dueNow() {
	e.t.Helper()
	e.exec(`UPDATE notification_job SET run_at = now() WHERE status = 'pending'`)
}

type workerJob struct {
	Status   string
	Attempts int
	Delay    float64
	Code     *string
}

func (e *memberEnv) workerJob(ticketID int64, trigger string) workerJob {
	e.t.Helper()
	var j workerJob
	if err := e.pool.QueryRow(context.Background(), `SELECT status, attempts, extract(epoch FROM run_at - now())::float8, last_error_code FROM notification_job WHERE ticket_id = $1 AND trigger = $2`, ticketID, trigger).Scan(&j.Status, &j.Attempts, &j.Delay, &j.Code); err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *memberEnv) attempts(ticketID int64, trigger string) []string {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT a.outcome || ':' || coalesce(a.error_code, '') || ':' || coalesce(a.provider_status::text, '') FROM notification_attempt a JOIN notification_job j ON j.id = a.job_id WHERE j.ticket_id = $1 AND j.trigger = $2 ORDER BY a.attempt`, ticketID, trigger)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

type deliveryEvent struct {
	Version   int64
	ActorType string
	Payload   map[string]string
	Raw       string
}

func (e *memberEnv) deliveryEvents(ticketID int64) []deliveryEvent {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT version, actor_type, payload::text FROM queue_event WHERE queue_id = $1 AND ticket_id = $2 AND type = 'delivery_status_changed' ORDER BY version`, e.q.ID, ticketID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []deliveryEvent
	for rows.Next() {
		var ev deliveryEvent
		if err := rows.Scan(&ev.Version, &ev.ActorType, &ev.Raw); err != nil {
			e.t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(ev.Raw), &ev.Payload); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func (e *memberEnv) deliveryStatus(ticketID int64) string {
	e.t.Helper()
	var s *string
	if err := e.pool.QueryRow(context.Background(), `SELECT last_delivery_status FROM ticket WHERE id = $1 AND (last_delivery_status IS NULL) = (last_delivery_at IS NULL)`, ticketID).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	if s == nil {
		return ""
	}
	return *s
}

func newFakeWorker(e *memberEnv, outcomes map[int64][]string) (*notify.Worker, *fakeChannel) {
	ch := &fakeChannel{outcomes: outcomes}
	return notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), ch), ch
}

type testPushService struct {
	t      *testing.T
	srv    *httptest.Server
	vapid  *ecdsa.PrivateKey
	ua     *ecdh.PrivateKey
	auth   []byte
	mu     sync.Mutex
	pushes []testPush
}

type testPush struct {
	path    string
	header  http.Header
	payload map[string]any
}

func newTestPushService(t *testing.T) *testPushService {
	t.Helper()
	vapid, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ua, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s := &testPushService{t: t, vapid: vapid, ua: ua, auth: make([]byte, 16)}
	_, _ = rand.Read(s.auth)
	s.srv = httptest.NewTLSServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *testPushService) config() config.VAPIDConfig {
	own, _ := s.vapid.PublicKey.Bytes()
	return config.VAPIDConfig{PublicKey: base64.RawURLEncoding.EncodeToString(own), PrivateKey: s.vapid, Subject: "mailto:ops@example.test"}
}

func (s *testPushService) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/gone"):
		w.WriteHeader(http.StatusGone)
		return
	case strings.HasPrefix(r.URL.Path, "/missing"):
		w.WriteHeader(http.StatusNotFound)
		return
	}
	body, _ := io.ReadAll(r.Body)
	plain, err := s.decrypt(body)
	if err != nil {
		s.t.Errorf("decrypt push: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var payload map[string]any
	if err := json.Unmarshal(plain, &payload); err != nil {
		s.t.Errorf("decode push %q: %v", plain, err)
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "vapid t=") {
		s.t.Errorf("authorization = %q", r.Header.Get("Authorization"))
	}
	s.mu.Lock()
	s.pushes = append(s.pushes, testPush{path: r.URL.Path, header: r.Header.Clone(), payload: payload})
	s.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
}

func (s *testPushService) received() []testPush {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]testPush(nil), s.pushes...)
}

func (s *testPushService) decrypt(body []byte) ([]byte, error) {
	if len(body) < 86 || body[20] != 65 {
		return nil, io.ErrUnexpectedEOF
	}
	salt := body[:16]
	as, err := ecdh.P256().NewPublicKey(body[21:86])
	if err != nil {
		return nil, err
	}
	secret, err := s.ua.ECDH(as)
	if err != nil {
		return nil, err
	}
	info := append(append([]byte("WebPush: info\x00"), s.ua.PublicKey().Bytes()...), as.Bytes()...)
	ikm, _ := hkdf.Key(sha256.New, secret, s.auth, string(info), 32)
	cek, _ := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: aes128gcm\x00", 16)
	nonce, _ := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: nonce\x00", 12)
	block, _ := aes.NewCipher(cek)
	gcm, _ := cipher.NewGCM(block)
	plain, err := gcm.Open(nil, nonce, body[86:], nil)
	if err != nil {
		return nil, err
	}
	if len(plain) == 0 || plain[len(plain)-1] != 0x02 {
		return nil, io.ErrUnexpectedEOF
	}
	return plain[:len(plain)-1], nil
}

func (s *testPushService) subscribe(e *memberEnv, token, path string) {
	e.t.Helper()
	body := map[string]any{
		"endpoint": s.srv.URL + path,
		"keys": map[string]any{
			"p256dh": base64.RawURLEncoding.EncodeToString(s.ua.PublicKey().Bytes()),
			"auth":   base64.RawURLEncoding.EncodeToString(s.auth),
		},
	}
	res := e.do(http.MethodPost, "/tickets/"+token+"/push-subscriptions", "", body)
	if res.status != http.StatusCreated {
		e.t.Fatalf("subscribe status = %d, body %s", res.status, res.body)
	}
}

func TestWorkerSendsWebPush(t *testing.T) {
	e := newMemberEnvWith(t, true)
	push := newTestPushService(t)
	w := notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), notify.NewWebPush(postgresql.NewStore(e.pool), push.config(), push.srv.Client()))
	tokens := e.waiting(2)
	id := e.ticketID(tokens[1])
	push.subscribe(e, tokens[1], "/send/live")
	push.subscribe(e, tokens[1], "/gone/old")
	before := e.version()
	if n := e.runWorker(w); n != 1 {
		t.Fatalf("worker ran %d jobs, want 1", n)
	}
	got := push.received()
	if len(got) != 1 || got[0].path != "/send/live" {
		t.Fatalf("pushes = %+v", got)
	}
	ref := ticketRef(hashToken(tokens[1]))
	h := got[0].header
	if h.Get("Topic") != ref || h.Get("Urgency") != "normal" || h.Get("TTL") != "3600" || h.Get("Content-Encoding") != "aes128gcm" {
		t.Fatalf("headers = %v", h)
	}
	p := got[0].payload
	if p["v"] != float64(1) || p["ticket_ref"] != ref || p["trigger"] != "joined" || p["tag"] != ref+":joined" || p["require_interaction"] != false || len(p) != 7 {
		t.Fatalf("payload = %v", p)
	}
	if title, _ := p["title"].(string); !strings.Contains(title, e.q.Name) {
		t.Fatalf("title = %v", p["title"])
	}
	if body, _ := p["body"].(string); !strings.HasPrefix(body, "Ticket #2: 1 person ahead of you") {
		t.Fatalf("body = %v", p["body"])
	}
	if e.subscriptions(tokens[1]) != 1 {
		t.Fatalf("subscriptions = %d, want the gone one deleted", e.subscriptions(tokens[1]))
	}
	if j := e.workerJob(id, notify.TriggerJoined); j.Status != "sent" || j.Attempts != 1 {
		t.Fatalf("job = %+v", j)
	}
	if a := e.attempts(id, notify.TriggerJoined); len(a) != 1 || a[0] != "delivered::201" {
		t.Fatalf("attempts = %v", a)
	}
	if s := e.deliveryStatus(id); s != "sent" {
		t.Fatalf("delivery status = %q", s)
	}
	evs := e.deliveryEvents(id)
	if len(evs) != 1 || evs[0].Version != before+1 || e.version() != before+1 || evs[0].ActorType != "system" {
		t.Fatalf("events = %+v, version %d -> %d", evs, before, e.version())
	}
	if evs[0].Payload["status"] != "sent" || evs[0].Payload["trigger"] != "joined" || evs[0].Payload["channel"] != "web_push" || len(evs[0].Payload) != 3 {
		t.Fatalf("event payload = %v", evs[0].Payload)
	}
	if strings.Contains(evs[0].Raw, tokens[1]) || strings.Contains(evs[0].Raw, push.srv.URL) {
		t.Fatalf("event holds a token or endpoint: %s", evs[0].Raw)
	}
	e.called(e.call(e.staff, id))
	e.runWorker(w)
	got = push.received()
	if len(got) != 2 || got[1].payload["trigger"] != "called" || got[1].payload["require_interaction"] != true || got[1].header.Get("Urgency") != "high" || got[1].header.Get("TTL") != "600" {
		t.Fatalf("called push = %+v", got[len(got)-1])
	}
}

func TestWorkerFailsWhenEverySubscriptionIsGone(t *testing.T) {
	e := newMemberEnvWith(t, true)
	push := newTestPushService(t)
	w := notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), notify.NewWebPush(postgresql.NewStore(e.pool), push.config(), push.srv.Client()))
	tokens := e.waiting(1)
	id := e.ticketID(tokens[0])
	push.subscribe(e, tokens[0], "/gone/a")
	push.subscribe(e, tokens[0], "/missing/b")
	before := e.version()
	e.runWorker(w)
	if e.subscriptions(tokens[0]) != 0 {
		t.Fatalf("subscriptions = %d, want none", e.subscriptions(tokens[0]))
	}
	if j := e.workerJob(id, notify.TriggerJoined); j.Status != "failed" || j.Attempts != 1 || j.Code == nil || *j.Code != "subscription_gone" {
		t.Fatalf("job = %+v", j)
	}
	if a := e.attempts(id, notify.TriggerJoined); len(a) != 1 || !strings.HasPrefix(a[0], "permanent:subscription_gone:") {
		t.Fatalf("attempts = %v", a)
	}
	if s := e.deliveryStatus(id); s != "failed" {
		t.Fatalf("delivery status = %q", s)
	}
	if evs := e.deliveryEvents(id); len(evs) != 1 || evs[0].Payload["status"] != "failed" || e.version() != before+1 {
		t.Fatalf("events = %+v", evs)
	}
}

func TestWorkerRetriesTransientFailures(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1])}
	e.subscribe(tokens[0], 1)
	e.subscribe(tokens[1], 2)
	w, ch := newFakeWorker(e, map[int64][]string{
		ids[0]: {notify.OutcomeTransient, notify.OutcomeTransient, notify.OutcomeTransient, notify.OutcomeTransient},
		ids[1]: {notify.OutcomeTransient},
	})
	for i, want := range []time.Duration{10 * time.Second, 40 * time.Second, 160 * time.Second} {
		e.runWorker(w)
		j := e.workerJob(ids[0], notify.TriggerJoined)
		if j.Status != "pending" || j.Attempts != i+1 || j.Delay < want.Seconds()-2 || j.Delay > want.Seconds() || j.Code == nil || *j.Code != "push_service_unavailable" {
			t.Fatalf("after attempt %d: job = %+v, want retry in %v", i+1, j, want)
		}
		if n := e.runWorker(w); n != 0 && i == 0 {
			t.Fatalf("a job ran before its retry time (%d)", n)
		}
		if i == 0 {
			if j := e.workerJob(ids[1], notify.TriggerJoined); j.Status != "pending" {
				t.Fatalf("second ticket job = %+v", j)
			}
		}
		if len(e.deliveryEvents(ids[0])) != 0 || e.deliveryStatus(ids[0]) != "" {
			t.Fatal("a retry changed the delivery status")
		}
		e.dueNow()
	}
	e.runWorker(w)
	if j := e.workerJob(ids[0], notify.TriggerJoined); j.Status != "failed" || j.Attempts != 4 {
		t.Fatalf("final job = %+v", j)
	}
	if a := e.attempts(ids[0], notify.TriggerJoined); len(a) != 4 || a[3] != "transient:push_service_unavailable:503" {
		t.Fatalf("attempts = %v", a)
	}
	if ch.sends(ids[0], notify.TriggerJoined) != 4 {
		t.Fatalf("sends = %d, want 4", ch.sends(ids[0], notify.TriggerJoined))
	}
	if e.deliveryStatus(ids[0]) != "failed" || len(e.deliveryEvents(ids[0])) != 1 {
		t.Fatal("final failure did not set the delivery status once")
	}
	if j := e.workerJob(ids[1], notify.TriggerJoined); j.Status != "sent" || j.Attempts != 2 {
		t.Fatalf("recovered job = %+v", j)
	}
	if a := e.attempts(ids[1], notify.TriggerJoined); len(a) != 2 || a[1] != "delivered::201" {
		t.Fatalf("recovered attempts = %v", a)
	}
	if e.deliveryStatus(ids[1]) != "sent" {
		t.Fatal("recovered ticket not marked sent")
	}
	e.dueNow()
	if n := e.runWorker(w); n != 0 {
		t.Fatalf("finished jobs ran again (%d)", n)
	}
}

func TestWorkerDropsStaleJobs(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(4)
	ids := make([]int64, len(tokens))
	for i, token := range tokens {
		ids[i] = e.ticketID(token)
		e.subscribe(token, i+1)
	}
	w, ch := newFakeWorker(e, nil)
	e.runWorker(w)
	e.exec(`DELETE FROM notification_attempt`)
	e.exec(`DELETE FROM queue_event WHERE type = 'delivery_status_changed'`)
	e.exec(`UPDATE ticket SET last_delivery_status = NULL, last_delivery_at = NULL`)

	e.called(e.call(e.staff, ids[0]))
	e.done(e.act(e.staff, actServe, ids[0], nil))
	e.queueAction("pause", nil)
	e.queueAction("resume", nil)
	if res := e.patchToken(tokens[2], map[string]any{"notifications_on": false}); res.status != http.StatusOK {
		t.Fatalf("patch status = %d, body %s", res.status, res.body)
	}
	e.runWorker(w)
	if n := ch.sends(ids[0], notify.TriggerCalled); n != 0 {
		t.Fatal("a called message went to a served ticket")
	}
	if j := e.workerJob(ids[0], notify.TriggerCalled); j.Status != "stale" || j.Attempts != 0 {
		t.Fatalf("called job = %+v", j)
	}
	for _, id := range ids[1:] {
		var paused, open int
		paused = e.count(`SELECT count(*) FROM notification_job WHERE ticket_id = $1 AND trigger = 'queue_status' AND params->>'queue_state' = 'paused' AND status = 'stale'`, id)
		open = e.count(`SELECT count(*) FROM notification_job WHERE ticket_id = $1 AND trigger = 'queue_status' AND params->>'queue_state' = 'open' AND status = $2`, id, map[bool]string{true: "stale", false: "sent"}[id == ids[2]])
		if paused != 1 || open != 1 {
			t.Fatalf("ticket %d: paused stale %d, open %d", id, paused, open)
		}
	}
	if sent := ch.sends(ids[1], notify.TriggerQueueStatus) + ch.sends(ids[3], notify.TriggerQueueStatus); sent != 2 || ch.sends(ids[2], notify.TriggerQueueStatus) != 0 {
		t.Fatalf("sent %d queue status messages, want the two resume messages", sent)
	}
	if n := e.count(`SELECT count(*) FROM notification_attempt a JOIN notification_job j ON j.id = a.job_id WHERE j.status = 'stale'`); n != 0 {
		t.Fatalf("%d attempts for stale jobs", n)
	}
	if n := e.count(`SELECT count(*) FROM notification_job WHERE status = 'stale' AND (finished_at IS NULL OR lease_until IS NOT NULL)`); n != 0 {
		t.Fatal("stale jobs not finished")
	}
	if e.deliveryStatus(ids[0]) != "" || e.deliveryStatus(ids[2]) != "" || len(e.deliveryEvents(ids[0])) != 0 {
		t.Fatal("a stale job changed the delivery status")
	}

	e.queueAction("pause", nil)
	e.setWebPush(e.q.ID, false)
	before := ch.total()
	e.runWorker(w)
	if ch.total() != before {
		t.Fatal("a message went out with the channel off")
	}
	if n := e.count(`SELECT count(*) FROM notification_job WHERE trigger = 'queue_status' AND status = 'stale'`); n != 6 {
		t.Fatalf("stale queue status jobs = %d, want 6", n)
	}
}

func TestWorkerAfterQueueDeleted(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1])}
	e.subscribe(tokens[0], 1)
	e.subscribe(tokens[1], 2)
	if res := e.as(e.host, http.MethodDelete, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString()); res.status != http.StatusNoContent {
		t.Fatalf("delete status = %d, body %s", res.status, res.body)
	}
	w, ch := newFakeWorker(e, nil)
	e.runWorker(w)
	for _, id := range ids {
		if j := e.workerJob(id, notify.TriggerJoined); j.Status != "stale" {
			t.Fatalf("joined job on a deleted queue = %+v", j)
		}
		if j := e.workerJob(id, notify.TriggerEnded); j.Status != "sent" {
			t.Fatalf("ended job = %+v", j)
		}
		if ch.sends(id, notify.TriggerEnded) != 1 || ch.sends(id, notify.TriggerJoined) != 0 {
			t.Fatalf("ticket %d sends: ended %d, joined %d", id, ch.sends(id, notify.TriggerEnded), ch.sends(id, notify.TriggerJoined))
		}
		if e.deliveryStatus(id) != "sent" || len(e.deliveryEvents(id)) != 0 {
			t.Fatalf("ticket %d: delivery %q, events %d", id, e.deliveryStatus(id), len(e.deliveryEvents(id)))
		}
	}
}

func TestWorkerDeliveryDoesNotBlockUndo(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	id := e.ticketID(tokens[0])
	e.subscribe(tokens[0], 1)
	w, _ := newFakeWorker(e, nil)
	e.called(e.call(e.staff, id))
	skipped := e.acted(e.staff, actSkip, id, nil)
	e.dueNow()
	e.runWorker(w)
	if j := e.workerJob(id, notify.TriggerEnded); j.Status != "sent" {
		t.Fatalf("ended job = %+v", j)
	}
	if evs := e.deliveryEvents(id); len(evs) == 0 || evs[len(evs)-1].Version <= skipped.Version {
		t.Fatalf("no delivery event after the skip: %+v", evs)
	}
	if res := e.undo(e.staff, skipped.Version); res.status != http.StatusOK {
		t.Fatalf("undo status = %d, body %s", res.status, res.body)
	}
}

func TestWorkerClaimsEachJobOnce(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(30)
	for i, token := range tokens {
		e.subscribe(token, i+1)
	}
	ch := &fakeChannel{}
	workers := []*notify.Worker{notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), ch), notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), ch), notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), ch)}
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() {
			for range 3 {
				if _, err := w.RunDue(context.Background()); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	for _, token := range tokens {
		if n := ch.sends(e.ticketID(token), notify.TriggerJoined); n != 1 {
			t.Fatalf("ticket sent %d times", n)
		}
	}
	if n := e.count(`SELECT count(*) FROM notification_job WHERE status <> 'sent'`); n != 0 {
		t.Fatalf("%d jobs not sent", n)
	}
}

func TestWorkerReclaimsExpiredLease(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1])}
	e.subscribe(tokens[0], 1)
	e.subscribe(tokens[1], 2)
	e.exec(`UPDATE notification_job SET status = 'running', lease_until = now() - interval '1 second' WHERE ticket_id = $1`, ids[0])
	e.exec(`UPDATE notification_job SET status = 'running', lease_until = now() + interval '1 minute' WHERE ticket_id = $1`, ids[1])
	w, ch := newFakeWorker(e, nil)
	if n := e.runWorker(w); n != 1 {
		t.Fatalf("worker ran %d jobs, want the expired one", n)
	}
	if ch.sends(ids[0], notify.TriggerJoined) != 1 || ch.sends(ids[1], notify.TriggerJoined) != 0 {
		t.Fatal("wrong job sent")
	}
	if j := e.workerJob(ids[1], notify.TriggerJoined); j.Status != "running" {
		t.Fatalf("leased job = %+v", j)
	}
}

func TestWorkerRunStopsOnCancel(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(1)
	id := e.ticketID(tokens[0])
	w, ch := newFakeWorker(e, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Run(ctx)
		close(done)
	}()
	e.subscribe(tokens[0], 1)
	w.Wake()
	deadline := time.Now().Add(5 * time.Second)
	for ch.sends(id, notify.TriggerJoined) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if ch.sends(id, notify.TriggerJoined) != 1 {
		t.Fatal("woken worker did not send")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop")
	}
	if e.workerJob(id, notify.TriggerJoined).Status != "sent" {
		t.Fatal("job not recorded before stop")
	}
}

type hangingChannel struct{}

func (hangingChannel) Name() string {
	return notify.ChannelWebPush
}

func (hangingChannel) Send(ctx context.Context, _ notify.Delivery) (notify.Result, error) {
	<-ctx.Done()
	return notify.Result{Outcome: notify.OutcomeTransient, ErrorCode: "network_error"}, nil
}

func TestWorkerRecordsAfterASlowSend(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(1)
	id := e.ticketID(tokens[0])
	e.subscribe(tokens[0], 1)
	w := notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), hangingChannel{}).WithSendTimeout(100 * time.Millisecond)
	e.runWorker(w)
	if j := e.workerJob(id, notify.TriggerJoined); j.Status != "pending" || j.Attempts != 1 || j.Code == nil || *j.Code != "network_error" {
		t.Fatalf("job = %+v", j)
	}
	if a := e.attempts(id, notify.TriggerJoined); len(a) != 1 || a[0] != "transient:network_error:" {
		t.Fatalf("attempts = %v", a)
	}
}

func TestMemberTicketShowsDeliveryStatus(t *testing.T) {
	e := newMemberEnvWith(t, true)
	push := newTestPushService(t)
	w := notify.NewWorker(postgresql.NewStore(e.pool), zap.NewNop().Sugar(), notify.NewWebPush(postgresql.NewStore(e.pool), push.config(), push.srv.Client()))
	tokens := e.waiting(3)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1]), e.ticketID(tokens[2])}
	push.subscribe(e, tokens[0], "/send/ok")
	push.subscribe(e, tokens[1], "/gone/a")

	views := func() map[int64][]memberTicket {
		out := map[int64][]memberTicket{}
		for _, id := range ids {
			out[id] = append(out[id], e.getTicket(e.staff, id))
		}
		for _, mt := range e.list(e.staff, "").Items {
			out[mt.ID] = append(out[mt.ID], mt)
		}
		for _, mt := range e.dashboard(e.staff).Tickets {
			out[mt.ID] = append(out[mt.ID], mt.memberTicket)
		}
		return out
	}

	for id, vs := range views() {
		if len(vs) != 3 {
			t.Fatalf("ticket %d seen %d times, want 3", id, len(vs))
		}
		for _, v := range vs {
			if v.LastDeliveryStatus != nil || v.LastDeliveryAt != nil {
				t.Fatalf("ticket %d shows delivery %v %v before any send", id, v.LastDeliveryStatus, v.LastDeliveryAt)
			}
		}
	}

	e.runWorker(w)

	want := map[int64]string{ids[0]: "sent", ids[1]: "failed", ids[2]: ""}
	for id, vs := range views() {
		for _, v := range vs {
			if want[id] == "" {
				if v.LastDeliveryStatus != nil || v.LastDeliveryAt != nil {
					t.Fatalf("ticket %d shows delivery %v %v with no attempt", id, v.LastDeliveryStatus, v.LastDeliveryAt)
				}
				continue
			}
			if v.LastDeliveryStatus == nil || *v.LastDeliveryStatus != want[id] || v.LastDeliveryAt == nil || v.LastDeliveryAt.Location() != time.UTC {
				t.Fatalf("ticket %d delivery = %v %v, want %s", id, v.LastDeliveryStatus, v.LastDeliveryAt, want[id])
			}
		}
	}
}

type attemptCounts struct {
	sent, retry, failed, lags float64
}

func webPushAttempts(t *testing.T) attemptCounts {
	t.Helper()
	m := metricSamples(t)
	return attemptCounts{
		sent:   m[`notification_attempts_total{channel="web_push",result="sent"}`],
		retry:  m[`notification_attempts_total{channel="web_push",result="retry"}`],
		failed: m[`notification_attempts_total{channel="web_push",result="failed"}`],
		lags:   m[`notification_lag_seconds_count{channel="web_push"}`],
	}
}

func (c attemptCounts) since(before attemptCounts) attemptCounts {
	return attemptCounts{sent: c.sent - before.sent, retry: c.retry - before.retry, failed: c.failed - before.failed, lags: c.lags - before.lags}
}

func webPushLagSum(t *testing.T) float64 {
	t.Helper()
	return metricSamples(t)[`notification_lag_seconds_sum{channel="web_push"}`]
}

func (e *memberEnv) subscribedJobs(n int) []int64 {
	e.t.Helper()
	ids := make([]int64, n)
	for i, token := range e.waiting(n) {
		ids[i] = e.ticketID(token)
		e.subscribe(token, i+1)
	}
	e.exec(`UPDATE notification_job SET run_at = now() + interval '1 hour'`)
	return ids
}

func (e *memberEnv) dueSince(ticketID int64, age time.Duration) {
	e.t.Helper()
	e.exec(`UPDATE notification_job SET run_at = CASE WHEN ticket_id = $1 THEN now() - $2 * interval '1 second' ELSE now() + interval '1 hour' END WHERE status = 'pending'`, ticketID, age.Seconds())
}

func TestWorkerCountsAttempts(t *testing.T) {
	e := newMemberEnvWith(t, true)
	ids := e.subscribedJobs(6)
	w, _ := newFakeWorker(e, map[int64][]string{
		ids[1]: {notify.OutcomeTransient},
		ids[2]: {notify.OutcomePermanent},
		ids[3]: {notify.OutcomeTransient},
	})
	e.exec(`UPDATE notification_job SET attempts = max_attempts - 1 WHERE ticket_id = $1`, ids[3])
	e.exec(`UPDATE notification_job SET params = '{"people_ahead": "many"}' WHERE ticket_id = $1`, ids[4])
	e.exec(`UPDATE ticket SET notifications_on = false WHERE id = $1`, ids[5])
	for i, c := range []struct {
		name string
		want attemptCounts
	}{
		{"delivered", attemptCounts{sent: 1, lags: 1}},
		{"temporary failure", attemptCounts{retry: 1}},
		{"permanent failure", attemptCounts{failed: 1}},
		{"temporary failure on the last attempt", attemptCounts{failed: 1}},
		{"invalid params", attemptCounts{failed: 1}},
		{"stale", attemptCounts{}},
	} {
		before := webPushAttempts(t)
		e.dueSince(ids[i], 0)
		if n := e.runWorker(w); n != 1 {
			t.Fatalf("%s: worker ran %d jobs, want 1", c.name, n)
		}
		if got := webPushAttempts(t).since(before); got != c.want {
			t.Errorf("%s: counted %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestWorkerCountsNothingWhenTheLeaseIsLost(t *testing.T) {
	e := newMemberEnvWith(t, true)
	ids := e.subscribedJobs(2)
	w, ch := newFakeWorker(e, map[int64][]string{ids[1]: {notify.OutcomeTransient}})
	ch.onSend = func(d notify.Delivery) {
		if _, err := e.pool.Exec(context.Background(), `UPDATE notification_job SET lease_until = lease_until + interval '1 second' WHERE ticket_id = $1 AND status = 'running'`, d.TicketID); err != nil {
			t.Error(err)
		}
	}
	for _, id := range ids {
		before := webPushAttempts(t)
		e.dueSince(id, 0)
		e.runWorker(w)
		if j := e.workerJob(id, notify.TriggerJoined); ch.sends(id, notify.TriggerJoined) != 1 || j.Status != "running" || len(e.attempts(id, notify.TriggerJoined)) != 0 {
			t.Fatalf("the lease was not lost: job = %+v", j)
		}
		if got := webPushAttempts(t).since(before); got != (attemptCounts{}) {
			t.Errorf("counted %+v for a lost lease", got)
		}
	}
}

type rollbackStore struct{ postgresql.Store }

func (s rollbackStore) InTx(ctx context.Context, fn func(repo.Querier) error) error {
	return s.Store.InTx(ctx, func(q repo.Querier) error {
		if err := fn(q); err != nil {
			return err
		}
		return errors.New("commit refused")
	})
}

func TestWorkerCountsNothingWhenTheResultIsNotCommitted(t *testing.T) {
	e := newMemberEnvWith(t, true)
	ids := e.subscribedJobs(2)
	ch := &fakeChannel{outcomes: map[int64][]string{ids[1]: {notify.OutcomeTransient}}}
	w := notify.NewWorker(rollbackStore{postgresql.NewStore(e.pool)}, zap.NewNop().Sugar(), ch)
	for _, id := range ids {
		before := webPushAttempts(t)
		e.dueSince(id, 0)
		e.runWorker(w)
		if j := e.workerJob(id, notify.TriggerJoined); ch.sends(id, notify.TriggerJoined) != 1 || j.Status != "running" || len(e.attempts(id, notify.TriggerJoined)) != 0 {
			t.Fatalf("the result was stored: job = %+v", j)
		}
		if got := webPushAttempts(t).since(before); got != (attemptCounts{}) {
			t.Errorf("counted %+v for a result that was not committed", got)
		}
	}
}

type slowStore struct {
	postgresql.Store
	delay time.Duration
}

func (s slowStore) InTx(ctx context.Context, fn func(repo.Querier) error) error {
	time.Sleep(s.delay)
	return s.Store.InTx(ctx, fn)
}

func TestWorkerMeasuresLag(t *testing.T) {
	const (
		overdue    = 30 * time.Second
		sendTime   = 200 * time.Millisecond
		storeDelay = time.Second
	)
	e := newMemberEnvWith(t, true)
	ids := e.subscribedJobs(3)
	ch := &fakeChannel{
		outcomes: map[int64][]string{ids[1]: {notify.OutcomePermanent}, ids[2]: {notify.OutcomeTransient}},
		onSend:   func(notify.Delivery) { time.Sleep(sendTime) },
	}
	w := notify.NewWorker(slowStore{postgresql.NewStore(e.pool), storeDelay}, zap.NewNop().Sugar(), ch)

	before, sum := webPushAttempts(t), webPushLagSum(t)
	start := time.Now()
	e.dueSince(ids[0], overdue)
	e.runWorker(w)
	elapsed := time.Since(start)
	if got := webPushAttempts(t).since(before); got.sent != 1 || got.lags != 1 {
		t.Fatalf("counted %+v, want one sent message with its lag", got)
	}
	lag := webPushLagSum(t) - sum
	if least := (overdue + sendTime).Seconds(); lag < least {
		t.Errorf("lag = %vs, want at least %vs", lag, least)
	}
	if most := (overdue + elapsed - storeDelay).Seconds(); lag > most {
		t.Errorf("lag = %vs, want at most %vs: storing the result is not part of it", lag, most)
	}

	for _, id := range ids[1:] {
		before, sum := webPushAttempts(t), webPushLagSum(t)
		e.dueSince(id, overdue)
		e.runWorker(w)
		if got := webPushAttempts(t).since(before); got.lags != 0 || webPushLagSum(t) != sum || got.failed+got.retry != 1 {
			t.Errorf("counted %+v for a message that was not sent", got)
		}
	}

	const firstDelay = 10 * time.Second
	before, sum = webPushAttempts(t), webPushLagSum(t)
	start = time.Now()
	e.dueSince(ids[2], overdue)
	e.runWorker(w)
	elapsed = time.Since(start)
	if got := webPushAttempts(t).since(before); got.sent != 1 || got.lags != 1 {
		t.Fatalf("counted %+v for a message sent at the second attempt, want one with its lag", got)
	}
	lag = webPushLagSum(t) - sum
	if least := (firstDelay + overdue + sendTime).Seconds(); lag < least {
		t.Errorf("lag after a retry = %vs, want at least %vs", lag, least)
	}
	if most := (firstDelay + overdue + elapsed - storeDelay).Seconds(); lag > most {
		t.Errorf("lag after a retry = %vs, want at most %vs", lag, most)
	}
}
