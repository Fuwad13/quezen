package ticket

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func newPushEnv(t *testing.T, webPush bool) *env {
	t.Helper()
	pool := pgtest.New(t)
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core).Sugar()
	svc := NewService(postgresql.NewStore(pool), testAppURL+"/", testSecret()).WithWebPush(webPush)
	h := NewHandler(svc, logger,
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Minute),
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Hour)).
		WithAuth(fakeAuth(pool, false), fakeAuth(pool, true))
	r := chi.NewRouter()
	r.Use(httpx.RequestLogger(logger, ticketPath))
	r.Route("/api/v1", h.Routes)
	return &env{t: t, pool: pool, router: r, logs: logs}
}

func pushKey(seed byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func pushBody(endpoint string, seed byte) map[string]any {
	return map[string]any{
		"endpoint":       endpoint,
		"expirationTime": nil,
		"keys":           map[string]any{"p256dh": pushKey(seed, 65), "auth": pushKey(seed, 16)},
	}
}

func pushEndpoint(n int) string {
	return fmt.Sprintf("https://push.example.test/send/secret-endpoint-%d", n)
}

func (e *env) subscriptions(token string) int {
	e.t.Helper()
	return e.count(`SELECT count(*) FROM push_subscription s JOIN ticket t ON t.id = s.ticket_id WHERE t.token_hash = $1`, hashToken(token))
}

func (e *env) problemCode(res result) string {
	e.t.Helper()
	var p httpx.Problem
	res.json(e.t, &p)
	return p.Code
}

func (e *env) endTicket(token, state string) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `UPDATE ticket SET state = $2, ended_at = CASE WHEN $2 IN ('waiting', 'called') THEN NULL ELSE now() END, called_at = CASE WHEN $2 = 'called' THEN now() ELSE called_at END, counter_id = CASE WHEN $2 IN ('called', 'serving') THEN (SELECT c.id FROM counter c WHERE c.queue_id = ticket.queue_id AND c.position = 1 AND c.removed_at IS NULL) ELSE counter_id END WHERE token_hash = $1`, hashToken(token), state); err != nil {
		e.t.Fatal(err)
	}
}

func TestPushSubscribeUpserts(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	path := "/tickets/" + j.Token + "/push-subscriptions"
	versionBefore := e.queueVersion(q.ID)
	eventsBefore := e.count(`SELECT count(*) FROM queue_event`)
	recordsBefore := e.count(`SELECT count(*) FROM idempotency_record`)

	res := e.do(http.MethodPost, path, "", pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusCreated {
		t.Fatalf("first = %d %s", res.status, res.body)
	}
	var first pushSubscriptionID
	res.json(t, &first)

	body := pushBody(pushEndpoint(1), 7)
	body["expirationTime"] = 1893456000000.0
	body["keys"].(map[string]any)["auth"] = pushKey(7, 16)
	res = e.do(http.MethodPost, path, "", body)
	if res.status != http.StatusOK {
		t.Fatalf("second = %d %s", res.status, res.body)
	}
	var second pushSubscriptionID
	res.json(t, &second)
	if second.ID != first.ID || e.subscriptions(j.Token) != 1 {
		t.Fatalf("ids %d %d rows %d", first.ID, second.ID, e.subscriptions(j.Token))
	}
	var auth []byte
	if err := e.pool.QueryRow(context.Background(), `SELECT auth FROM push_subscription WHERE id = $1`, first.ID).Scan(&auth); err != nil {
		t.Fatal(err)
	}
	if base64.RawURLEncoding.EncodeToString(auth) != pushKey(7, 16) {
		t.Fatalf("keys not updated")
	}
	if e.queueVersion(q.ID) != versionBefore || e.count(`SELECT count(*) FROM queue_event`) != eventsBefore || e.count(`SELECT count(*) FROM idempotency_record`) != recordsBefore {
		t.Fatal("subscribing changed queue state")
	}
}

func TestPushSubscribePaddedKeysAndSameEndpointOnTwoTickets(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	a, b := e.joined(q.Slug, "Ann"), e.joined(q.Slug, "Bob")
	body := pushBody(pushEndpoint(1), 3)
	body["keys"].(map[string]any)["auth"] = base64.URLEncoding.EncodeToString(make([]byte, 16))
	for _, tok := range []string{a.Token, b.Token} {
		if res := e.do(http.MethodPost, "/tickets/"+tok+"/push-subscriptions", "", body); res.status != http.StatusCreated {
			t.Fatalf("status %d %s", res.status, res.body)
		}
	}
	if e.count(`SELECT count(*) FROM push_subscription`) != 2 {
		t.Fatal("want two rows")
	}
}

func TestPushSubscribeValidation(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	path := "/tickets/" + j.Token + "/push-subscriptions"
	long := "https://push.example.test/" + strings.Repeat("a", 2049-len("https://push.example.test/"))
	with := func(f func(m map[string]any)) map[string]any {
		m := pushBody(pushEndpoint(1), 1)
		f(m)
		return m
	}
	keys := func(m map[string]any) map[string]any { return m["keys"].(map[string]any) }
	tests := []struct {
		name    string
		body    any
		pointer string
		code    string
	}{
		{"http endpoint", with(func(m map[string]any) { m["endpoint"] = "http://push.example.test/x" }), "/endpoint", "invalid_format"},
		{"no host", with(func(m map[string]any) { m["endpoint"] = "https://" }), "/endpoint", "invalid_format"},
		{"endpoint too long", with(func(m map[string]any) { m["endpoint"] = long }), "/endpoint", "too_long"},
		{"missing endpoint", with(func(m map[string]any) { delete(m, "endpoint") }), "/endpoint", "required"},
		{"p256dh 64 bytes", with(func(m map[string]any) { keys(m)["p256dh"] = pushKey(1, 64) }), "/keys/p256dh", "invalid_format"},
		{"p256dh 66 bytes", with(func(m map[string]any) { keys(m)["p256dh"] = pushKey(1, 66) }), "/keys/p256dh", "invalid_format"},
		{"auth 15 bytes", with(func(m map[string]any) { keys(m)["auth"] = pushKey(1, 15) }), "/keys/auth", "invalid_format"},
		{"auth 17 bytes", with(func(m map[string]any) { keys(m)["auth"] = pushKey(1, 17) }), "/keys/auth", "invalid_format"},
		{"auth bad base64", with(func(m map[string]any) { keys(m)["auth"] = "!!not base64!!" }), "/keys/auth", "invalid_format"},
		{"auth standard alphabet", with(func(m map[string]any) { keys(m)["auth"] = strings.Repeat("+/", 11) }), "/keys/auth", "invalid_format"},
		{"missing keys", with(func(m map[string]any) { delete(m, "keys") }), "/keys/p256dh", "required"},
		{"unknown field", with(func(m map[string]any) { m["extra"] = 1 }), "/extra", "unknown_field"},
		{"unknown key field", with(func(m map[string]any) { keys(m)["extra"] = "x" }), "/extra", "unknown_field"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := e.do(http.MethodPost, path, "", tt.body)
			if res.status != http.StatusUnprocessableEntity {
				t.Fatalf("status %d %s", res.status, res.body)
			}
			var p httpx.Problem
			res.json(t, &p)
			if p.Code != "validation_failed" || len(p.Errors) == 0 || p.Errors[0].Pointer != tt.pointer || p.Errors[0].Code != tt.code {
				t.Fatalf("problem %+v", p)
			}
		})
	}
	if res := e.do(http.MethodPost, path, "", "{nope"); res.status != http.StatusBadRequest || e.problemCode(res) != "malformed_request" {
		t.Fatalf("malformed = %d %s", res.status, res.body)
	}
	if e.subscriptions(j.Token) != 0 {
		t.Fatal("invalid bodies stored rows")
	}
	exactly := "https://push.example.test/" + strings.Repeat("a", 2048-len("https://push.example.test/"))
	if res := e.do(http.MethodPost, path, "", pushBody(exactly, 1)); res.status != http.StatusCreated {
		t.Fatalf("2048 chars = %d %s", res.status, res.body)
	}
}

func TestPushSubscribeRefusals(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	path := func(tok string) string { return "/tickets/" + tok + "/push-subscriptions" }

	for _, tok := range []string{"short", strings.Repeat("a", 22), strings.Repeat("!", 22)} {
		res := e.do(http.MethodPost, path(tok), "", pushBody(pushEndpoint(1), 1))
		if res.status != http.StatusNotFound || e.problemCode(res) != "not_found" {
			t.Fatalf("token %q = %d %s", tok, res.status, res.body)
		}
	}

	e.setWebPush(q.ID, false)
	res := e.do(http.MethodPost, path(j.Token), "", pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusConflict || e.problemCode(res) != "channel_disabled" {
		t.Fatalf("channel off = %d %s", res.status, res.body)
	}
	e.setWebPush(q.ID, true)

	for _, state := range []string{"served", "left", "no_show", "removed", "cancelled"} {
		e.endTicket(j.Token, state)
		res := e.do(http.MethodPost, path(j.Token), "", pushBody(pushEndpoint(1), 1))
		var p httpx.Problem
		res.json(t, &p)
		if res.status != http.StatusConflict || p.Code != "invalid_transition" || p.CurrentState != state {
			t.Fatalf("%s = %d %s", state, res.status, res.body)
		}
	}
	e.endTicket(j.Token, "called")
	if res := e.do(http.MethodPost, path(j.Token), "", pushBody(pushEndpoint(1), 1)); res.status != http.StatusCreated {
		t.Fatalf("called = %d %s", res.status, res.body)
	}

	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	res = e.do(http.MethodPost, path(j.Token), "", pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusGone || e.problemCode(res) != "queue_deleted" {
		t.Fatalf("deleted = %d %s", res.status, res.body)
	}
}

func TestPushSubscribeNeedsVapid(t *testing.T) {
	e := newPushEnv(t, false)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	res := e.do(http.MethodPost, "/tickets/"+j.Token+"/push-subscriptions", "", pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusConflict || e.problemCode(res) != "channel_disabled" {
		t.Fatalf("status %d %s", res.status, res.body)
	}
}

func TestPushSubscribeLimit(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	path := "/tickets/" + j.Token + "/push-subscriptions"
	for i := 1; i <= maxPushPerTicket; i++ {
		if res := e.do(http.MethodPost, path, "", pushBody(pushEndpoint(i), 1)); res.status != http.StatusCreated {
			t.Fatalf("#%d = %d %s", i, res.status, res.body)
		}
	}
	res := e.do(http.MethodPost, path, "", pushBody(pushEndpoint(99), 1))
	if res.status != http.StatusConflict || e.problemCode(res) != "subscription_limit" {
		t.Fatalf("over limit = %d %s", res.status, res.body)
	}
	if res := e.do(http.MethodPost, path, "", pushBody(pushEndpoint(3), 9)); res.status != http.StatusOK {
		t.Fatalf("existing at limit = %d %s", res.status, res.body)
	}
	other := e.joined(q.Slug, "Bob")
	if res := e.do(http.MethodPost, "/tickets/"+other.Token+"/push-subscriptions", "", pushBody(pushEndpoint(99), 1)); res.status != http.StatusCreated {
		t.Fatalf("other ticket = %d %s", res.status, res.body)
	}
}

func TestPushSubscribeLimitUnderRace(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	j := e.joined(q.Slug, "Ann")
	path := "/tickets/" + j.Token + "/push-subscriptions"
	done := make(chan int, 12)
	for i := 1; i <= 12; i++ {
		go func() { done <- e.do(http.MethodPost, path, "", pushBody(pushEndpoint(i), 1)).status }()
	}
	created := 0
	for range 12 {
		if <-done == http.StatusCreated {
			created++
		}
	}
	if created != maxPushPerTicket || e.subscriptions(j.Token) != maxPushPerTicket {
		t.Fatalf("created %d rows %d", created, e.subscriptions(j.Token))
	}
}

func TestPushUnsubscribe(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	a, b := e.joined(q.Slug, "Ann"), e.joined(q.Slug, "Bob")
	var sa, sb pushSubscriptionID
	e.do(http.MethodPost, "/tickets/"+a.Token+"/push-subscriptions", "", pushBody(pushEndpoint(1), 1)).json(t, &sa)
	e.do(http.MethodPost, "/tickets/"+b.Token+"/push-subscriptions", "", pushBody(pushEndpoint(2), 1)).json(t, &sb)
	del := func(tok string, id any) result {
		return e.do(http.MethodDelete, fmt.Sprintf("/tickets/%s/push-subscriptions/%v", tok, id), "", nil)
	}

	if res := del(a.Token, sb.ID); res.status != http.StatusNotFound || e.problemCode(res) != "not_found" {
		t.Fatalf("other's = %d %s", res.status, res.body)
	}
	if e.count(`SELECT count(*) FROM push_subscription`) != 2 {
		t.Fatal("other ticket's subscription was deleted")
	}
	for _, id := range []any{"abc", 0, -1, 99999} {
		if res := del(a.Token, id); res.status != http.StatusNotFound {
			t.Fatalf("id %v = %d", id, res.status)
		}
	}
	if res := del("short", sa.ID); res.status != http.StatusNotFound {
		t.Fatalf("bad token = %d", res.status)
	}
	if res := del(strings.Repeat("a", 22), sa.ID); res.status != http.StatusNotFound {
		t.Fatalf("unknown token = %d", res.status)
	}
	e.setWebPush(q.ID, false)
	e.endTicket(a.Token, "served")
	if res := del(a.Token, sa.ID); res.status != http.StatusNoContent || len(res.body) != 0 {
		t.Fatalf("delete = %d %s", res.status, res.body)
	}
	if res := del(a.Token, sa.ID); res.status != http.StatusNotFound {
		t.Fatalf("repeat = %d", res.status)
	}
	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	if res := del(b.Token, sb.ID); res.status != http.StatusGone || e.problemCode(res) != "queue_deleted" {
		t.Fatalf("deleted = %d %s", res.status, res.body)
	}
}

func TestPushMyTickets(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	ann, bob := e.user("Annabel"), e.user("Bobby")
	mine := e.joinedAs(ann, q.Slug)
	guest := e.joined(e.queue(0).Slug, "Guest")
	base := "/me/tickets/" + mine.Ticket.Ref + "/push-subscriptions"
	as := func(u caller, method, path string, body any) result {
		return e.doAs(u, method, path, "", body)
	}
	annC, bobC := caller{user: ann}, caller{user: bob}

	if res := e.doAs(caller{}, http.MethodPost, base, "", pushBody(pushEndpoint(1), 1)); res.status != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d", res.status)
	}
	if res := e.doAs(caller{auth: "token_expired"}, http.MethodPost, base, "", pushBody(pushEndpoint(1), 1)); res.status != http.StatusUnauthorized {
		t.Fatalf("expired = %d", res.status)
	}
	res := as(annC, http.MethodPost, base, pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusCreated {
		t.Fatalf("create = %d %s", res.status, res.body)
	}
	var id pushSubscriptionID
	res.json(t, &id)
	if res := as(annC, http.MethodPost, base, pushBody(pushEndpoint(1), 2)); res.status != http.StatusOK {
		t.Fatalf("again = %d %s", res.status, res.body)
	}
	if res := as(annC, http.MethodPost, base, pushBody("http://x.test/", 2)); res.status != http.StatusUnprocessableEntity {
		t.Fatalf("invalid = %d", res.status)
	}
	if res := as(bobC, http.MethodPost, base, pushBody(pushEndpoint(5), 1)); res.status != http.StatusNotFound {
		t.Fatalf("other user = %d", res.status)
	}
	if res := as(bobC, http.MethodDelete, fmt.Sprintf("%s/%d", base, id.ID), nil); res.status != http.StatusNotFound {
		t.Fatalf("other user delete = %d", res.status)
	}
	for _, ref := range []string{"short", strings.Repeat("A", 22), guest.Ticket.Ref} {
		p := "/me/tickets/" + ref + "/push-subscriptions"
		if res := as(annC, http.MethodPost, p, pushBody(pushEndpoint(6), 1)); res.status != http.StatusNotFound {
			t.Fatalf("ref %q = %d", ref, res.status)
		}
		if res := as(annC, http.MethodDelete, p+"/1", nil); res.status != http.StatusNotFound {
			t.Fatalf("ref %q delete = %d", ref, res.status)
		}
	}
	if e.count(`SELECT count(*) FROM push_subscription`) != 1 {
		t.Fatal("wrong rows")
	}
	e.setWebPush(q.ID, false)
	if res := as(annC, http.MethodPost, base, pushBody(pushEndpoint(7), 1)); res.status != http.StatusConflict || e.problemCode(res) != "channel_disabled" {
		t.Fatalf("channel off = %d %s", res.status, res.body)
	}
	if res := as(annC, http.MethodDelete, fmt.Sprintf("%s/%d", base, id.ID), nil); res.status != http.StatusNoContent {
		t.Fatalf("delete = %d %s", res.status, res.body)
	}
	e.setWebPush(q.ID, true)
	e.endTicket(mine.Token, "served")
	res = as(annC, http.MethodPost, base, pushBody(pushEndpoint(1), 1))
	if res.status != http.StatusConflict || e.problemCode(res) != "invalid_transition" {
		t.Fatalf("served = %d %s", res.status, res.body)
	}
	if _, err := e.pool.Exec(context.Background(), `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, q.ID); err != nil {
		t.Fatal(err)
	}
	if res := as(annC, http.MethodPost, base, pushBody(pushEndpoint(1), 1)); res.status != http.StatusGone {
		t.Fatalf("deleted = %d", res.status)
	}
	if res := as(annC, http.MethodDelete, base+"/1", nil); res.status != http.StatusGone {
		t.Fatalf("deleted delete = %d", res.status)
	}
}

func TestPushNeverLogsEndpointsOrKeys(t *testing.T) {
	e := newPushEnv(t, true)
	q := e.queue(0)
	ann := e.user("Annabel")
	mine := e.joinedAs(ann, q.Slug)
	j := e.joined(q.Slug, "Ann")
	body := pushBody(pushEndpoint(1), 4)
	bad := pushBody(pushEndpoint(2), 4)
	bad["keys"].(map[string]any)["auth"] = "short"
	var id pushSubscriptionID
	e.do(http.MethodPost, "/tickets/"+j.Token+"/push-subscriptions", "", body).json(t, &id)
	e.do(http.MethodPost, "/tickets/"+j.Token+"/push-subscriptions", "", bad)
	e.do(http.MethodPost, "/tickets/"+j.Token+"/push-subscriptions", "", "{broken secret-endpoint")
	e.do(http.MethodDelete, fmt.Sprintf("/tickets/%s/push-subscriptions/%d", j.Token, id.ID), "", nil)
	e.doAs(caller{user: ann}, http.MethodPost, "/me/tickets/"+mine.Ticket.Ref+"/push-subscriptions", "", body)
	e.doAs(caller{user: ann}, http.MethodPost, "/me/tickets/"+mine.Ticket.Ref+"/push-subscriptions", "", bad)

	entries := e.logs.All()
	if len(entries) == 0 {
		t.Fatal("nothing was logged")
	}
	secrets := []string{"secret-endpoint", "push.example.test", pushKey(4, 65), pushKey(4, 16), j.Token}
	for _, en := range entries {
		line := fmt.Sprintf("%s %v", en.Message, en.ContextMap())
		for _, s := range secrets {
			if strings.Contains(line, s) {
				t.Fatalf("log leaks %q: %s", s, line)
			}
		}
	}
}
