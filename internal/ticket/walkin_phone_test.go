package ticket

import (
	"encoding/csv"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const walkInPhone = "+8801712345678"

func (e *memberEnv) addedWithPhone(phone any) walkInResponse {
	e.t.Helper()
	res := e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim", "phone": phone})
	if res.status != http.StatusCreated {
		e.t.Fatalf("phone %q: status = %d, body %s", phone, res.status, res.body)
	}
	var out walkInResponse
	res.json(e.t, &out)
	return out
}

func wantPhone(t *testing.T, where string, got *phoneView, want string) {
	t.Helper()
	if got == nil || got.Full == nil || *got.Full != want || got.Last3 != want[len(want)-3:] {
		t.Fatalf("%s phone = %+v, want %s", where, got, want)
	}
}

func TestWalkInPhoneIsNormalised(t *testing.T) {
	e := newMemberEnv(t)
	for typed, want := range map[string]string{
		walkInPhone:                        walkInPhone,
		"  +880 1712-345678 ":              walkInPhone,
		"+880 (1712) 345-678":              walkInPhone,
		"+880\u00a01712\u2011345\u2013678": walkInPhone,
		"\u202a+8801712345678\u202c":       walkInPhone,
		"+1234567":                         "+1234567",
		"+123456789012345":                 "+123456789012345",
	} {
		wantPhone(t, fmt.Sprintf("%q", typed), e.addedWithPhone(typed).Ticket.Phone, want)
	}
}

func TestWalkInPhoneIsShownToMembers(t *testing.T) {
	e := newMemberEnv(t)
	got := e.addedWithPhone("+880 1712-345678").Ticket
	for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
		wantPhone(t, "dashboard", e.dashboard(user).Tickets[0].Phone, walkInPhone)
		wantPhone(t, "ticket", e.getTicket(user, got.ID).Phone, walkInPhone)
	}
	e.called(e.call(e.staff, got.ID))
	e.done(e.act(e.staff, actServe, got.ID, nil))
	from := e.svc.now().UTC().Format("2006-01-02")
	res := e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history?from=%s", e.q.ID, from), "", nil)
	var page struct {
		Items []struct {
			Phone *string `json:"phone"`
		} `json:"items"`
	}
	res.json(t, &page)
	if len(page.Items) != 1 || page.Items[0].Phone == nil || *page.Items[0].Phone != walkInPhone {
		t.Fatalf("history = %s", res.body)
	}
	res = e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history.csv?from=%s", e.q.ID, from), "", nil)
	records, err := csv.NewReader(strings.NewReader(string(res.body))).ReadAll()
	if err != nil || len(records) != 2 || records[1][2] != "'"+walkInPhone {
		t.Fatalf("csv = %v, %v", records, err)
	}
}

func TestWalkInWithoutPhone(t *testing.T) {
	e := newMemberEnv(t)
	for _, phone := range []any{nil, "", "   "} {
		if got := e.addedWithPhone(phone).Ticket.Phone; got != nil {
			t.Fatalf("phone %q stored as %+v", phone, got)
		}
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1 AND phone IS NULL`, e.q.ID); n != 3 {
		t.Fatalf("tickets without a phone = %d", n)
	}
}

func TestWalkInInvalidPhoneIsRefused(t *testing.T) {
	e := newMemberEnv(t)
	events := e.events()
	for _, phone := range []string{
		"01712345678", "8801712345678", "+0801712345678", "+123456", "+1234567890123456",
		"+88017abc45678", "++8801712345678", "+8801712345678 ext 5", "+৮৮০১৭১২৩৪৫৬৭৮", "+", "()", "+8801712345678\x00",
	} {
		p := e.wantProblem(e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim", "phone": phone}), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != "/phone" || p.Errors[0].Code != "invalid_format" {
			t.Fatalf("%q errors = %+v", phone, p.Errors)
		}
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 0 || e.events() != events {
		t.Fatalf("a refused walk-in left %d tickets", n)
	}
}

func TestWalkInPhoneRetry(t *testing.T) {
	e := newMemberEnv(t)
	key := uuid.NewString()
	body := map[string]any{"display_name": "Karim", "phone": walkInPhone}
	first := e.walkIn(e.staff, e.q.ID, key, body)
	again := e.walkIn(e.staff, e.q.ID, key, body)
	if first.status != http.StatusCreated || again.status != http.StatusOK {
		t.Fatalf("statuses %d, %d", first.status, again.status)
	}
	var a, b walkInResponse
	first.json(t, &a)
	again.json(t, &b)
	if a.Ticket.ID != b.Ticket.ID {
		t.Fatalf("retry made ticket %d, first was %d", b.Ticket.ID, a.Ticket.ID)
	}
	wantPhone(t, "retry", b.Ticket.Phone, walkInPhone)
	for _, other := range []map[string]any{
		{"display_name": "Karim", "phone": "+8801712345679"},
		{"display_name": "Karim"},
	} {
		e.wantProblem(e.walkIn(e.staff, e.q.ID, key, other), http.StatusUnprocessableEntity, "idempotency_key_reused")
	}
	if n := e.count(`SELECT count(*) FROM ticket WHERE queue_id = $1`, e.q.ID); n != 1 {
		t.Fatalf("tickets = %d", n)
	}
}

func TestWalkInPhoneStaysPrivate(t *testing.T) {
	e := newMemberEnv(t)
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core).Sugar()
	r := chi.NewRouter()
	r.Use(httpx.RequestLogger(logger, ticketPath))
	r.Route("/api/v1", NewMemberHandler(e.svc, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, _ := uuid.Parse(r.Header.Get(testUserHeader))
			next.ServeHTTP(w, r.WithContext(auth.ContextWithPrincipal(r.Context(), auth.Principal{User: repo.AppUser{ID: id}})))
		})
	}, logger).Routes)
	const digits = "1712345678"
	if res := e.walkInOn(r, e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim", "phone": walkInPhone}); res.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	e.wantProblem(e.walkInOn(r, e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim", "phone": walkInPhone + "999999"}), http.StatusUnprocessableEntity, "validation_failed")
	if logs.Len() == 0 {
		t.Fatal("no log entries captured")
	}
	for _, entry := range logs.All() {
		if line := entry.Message + fmt.Sprint(entry.ContextMap()); strings.Contains(line, digits) {
			t.Errorf("log entry contains the phone: %s", line)
		}
	}
	for _, table := range []string{"idempotency_record", "queue_event"} {
		if n := e.count(`SELECT count(*) FROM ` + table + ` AS x WHERE to_jsonb(x)::text LIKE '%` + digits + `%'`); n != 0 {
			t.Errorf("%s rows holding the phone = %d", table, n)
		}
	}
	other := e.joined(e.q.Slug, "Other").Token
	for _, path := range []string{"/public/queues/" + url.PathEscape(e.q.Slug), "/tickets/" + other} {
		res := e.as(uuid.Nil, http.MethodGet, path, "")
		if res.status != http.StatusOK || strings.Contains(string(res.body), digits) {
			t.Errorf("%s = %d, body %s", path, res.status, res.body)
		}
	}
}

func TestQueuePhoneCountryReachesTheDashboardOnly(t *testing.T) {
	e := newMemberEnv(t)
	if got := e.dashboard(e.staff).Queue.PhoneCountry; got != nil {
		t.Fatalf("phone_country before it is set = %q", *got)
	}
	version := e.version()
	if res := e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"phone_country": "bd"}); res.status != http.StatusOK {
		t.Fatalf("patch status = %d, body %s", res.status, res.body)
	}
	d := e.dashboard(e.staff)
	if d.Queue.PhoneCountry == nil || *d.Queue.PhoneCountry != "BD" || d.Version != version+1 {
		t.Fatalf("dashboard version %d queue %+v", d.Version, d.Queue)
	}
	wantPhone(t, "foreign number", e.addedWithPhone("+44 7911 123456").Ticket.Phone, "+447911123456")
	e.wantProblem(e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Karim", "phone": "01712345678"}), http.StatusUnprocessableEntity, "validation_failed")
	for _, path := range []string{"/public/queues/" + e.q.Slug, "/tickets/" + e.joined(e.q.Slug, "Ana").Token} {
		if res := e.as(uuid.Nil, http.MethodGet, path, ""); res.status != http.StatusOK || strings.Contains(string(res.body), "phone_country") {
			t.Errorf("%s = %d, body %s", path, res.status, res.body)
		}
	}
}
