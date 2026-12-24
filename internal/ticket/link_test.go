package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

const beforeTokenKey = 20261223135247

func (e *memberEnv) link(user uuid.UUID, queueID, ticketID int64) result {
	e.t.Helper()
	return e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/%d/link", queueID, ticketID), "")
}

func (e *memberEnv) linkURL(user uuid.UUID, ticketID int64) string {
	e.t.Helper()
	res := e.link(user, e.q.ID, ticketID)
	if res.status != http.StatusOK {
		e.t.Fatalf("link status = %d, body %s", res.status, res.body)
	}
	var out map[string]string
	res.json(e.t, &out)
	if len(out) != 1 {
		e.t.Fatalf("link answer = %v, want only status_url", out)
	}
	return out["status_url"]
}

func (e *memberEnv) opens(statusURL string, number int32) {
	e.t.Helper()
	res := e.as(uuid.Nil, http.MethodGet, "/tickets/"+e.tokenOf(statusURL), "")
	if res.status != http.StatusOK {
		e.t.Fatalf("status page = %d, body %s", res.status, res.body)
	}
	var view joinerTicket
	res.json(e.t, &view)
	if view.Ticket.Number != number {
		e.t.Fatalf("status page number = %d, want %d", view.Ticket.Number, number)
	}
}

func (e *memberEnv) signedInJoin(name string) joinResponse {
	e.t.Helper()
	got := e.joinedAs(e.env.user(name), e.q.Slug)
	if n := e.count(`SELECT count(*) FROM ticket WHERE token_hash = $1 AND user_id IS NOT NULL`, hashToken(got.Token)); n != 1 {
		e.t.Fatal("the join was not made with the account")
	}
	return got
}

func TestTicketLinkIsTheOriginalLink(t *testing.T) {
	e := newMemberEnv(t)
	walkIn := e.added(e.staff, "Karim")
	guest := e.joined(e.q.Slug, "Rahim")
	account := e.signedInJoin("Ana Account")

	cases := []struct {
		name   string
		id     int64
		number int32
		want   string
	}{
		{"walk-in", walkIn.Ticket.ID, walkIn.Ticket.Number, walkIn.StatusURL},
		{"guest join", e.ticketID(guest.Token), guest.Ticket.Number, guest.StatusURL},
		{"signed-in join", e.ticketID(account.Token), account.Ticket.Number, account.StatusURL},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := e.linkURL(e.staff, c.id)
			if got != c.want {
				t.Fatalf("status_url = %q, want %q", got, c.want)
			}
			e.opens(got, c.number)
		})
	}
}

func TestTicketLinkOnlyReads(t *testing.T) {
	e := newMemberEnv(t)
	id := e.added(e.staff, "Karim").Ticket.ID
	version := e.version()
	events := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, e.q.ID)
	first, second := e.linkURL(e.staff, id), e.linkURL(e.staff, id)
	if first != second {
		t.Fatalf("links differ: %q, %q", first, second)
	}
	if v := e.version(); v != version {
		t.Fatalf("version = %d, want %d", v, version)
	}
	if n := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, e.q.ID); n != events {
		t.Fatalf("events = %d, want %d", n, events)
	}
}

func TestTicketLinkInEveryState(t *testing.T) {
	e := newMemberEnv(t)
	got := e.added(e.staff, "Karim")
	for _, state := range append([]string{stateServing}, allTicketStates...) {
		e.setTicketState(got.Ticket.ID, state)
		if link := e.linkURL(e.staff, got.Ticket.ID); link != got.StatusURL {
			t.Errorf("%s: status_url = %q, want %q", state, link, got.StatusURL)
		}
	}
}

func TestTicketLinkAccess(t *testing.T) {
	e := newMemberEnv(t)
	got := e.added(e.staff, "Karim")
	id := got.Ticket.ID
	for name, user := range map[string]uuid.UUID{"host": e.host, "manager": e.manager, "staff": e.staff} {
		if link := e.linkURL(user, id); link != got.StatusURL {
			t.Errorf("%s: status_url = %q", name, link)
		}
	}
	e.wantProblem(e.link(uuid.Nil, e.q.ID, id), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.link(e.stranger, e.q.ID, id), http.StatusNotFound, "not_found")
	e.wantProblem(e.link(e.host, 999999, id), http.StatusNotFound, "not_found")
	e.wantProblem(e.link(e.host, e.q.ID, 999999), http.StatusNotFound, "not_found")
	e.wantProblem(e.as(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/tickets/nope/link", e.q.ID), ""), http.StatusNotFound, "not_found")

	other := e.queue(0)
	if err := repo.New(e.pool).AddQueueMember(t.Context(), repo.AddQueueMemberParams{QueueID: other.ID, UserID: e.host, Role: access.RoleHost}); err != nil {
		t.Fatal(err)
	}
	e.wantProblem(e.link(e.host, other.ID, id), http.StatusNotFound, "not_found")

	e.exec(`DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.operate'`)
	p := e.wantProblem(e.link(e.staff, e.q.ID, id), http.StatusForbidden, "forbidden")
	if p.RequiredPermission != access.TicketOperate {
		t.Fatalf("required_permission = %q", p.RequiredPermission)
	}

	e.exec(`UPDATE queue SET deleted_at = now(), state = 'closed' WHERE id = $1`, e.q.ID)
	e.wantProblem(e.link(e.host, e.q.ID, id), http.StatusNotFound, "not_found")
}

func TestTicketLinkUnavailable(t *testing.T) {
	e := newMemberEnv(t)
	id := e.added(e.staff, "Karim").Ticket.ID
	for name, key := range map[string]*uuid.UUID{"no key": nil, "wrong key": new(uuid.New())} {
		t.Run(name, func(t *testing.T) {
			e.exec(`UPDATE ticket SET token_key = $2 WHERE id = $1`, id, key)
			e.wantProblem(e.link(e.staff, e.q.ID, id), http.StatusConflict, "link_unavailable")
		})
	}
}

func TestTicketLinkAfterBackfill(t *testing.T) {
	e := newMemberEnv(t)
	walkIn := e.added(e.staff, "Karim")
	guest := e.joined(e.q.Slug, "Rahim")
	account := e.signedInJoin("Ana Account")

	db := stdlib.OpenDBFromPool(e.pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("../db/postgresql/migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(t.Context(), beforeTokenKey); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.pool.Reset()

	for want, id := range map[string]int64{
		walkIn.StatusURL:  walkIn.Ticket.ID,
		guest.StatusURL:   e.ticketID(guest.Token),
		account.StatusURL: e.ticketID(account.Token),
	} {
		if got := e.linkURL(e.staff, id); got != want {
			t.Errorf("status_url = %q, want %q", got, want)
		}
	}
}

func TestTicketLinkStaysPrivate(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	host := caller{user: s.host}
	queuePath := fmt.Sprintf("/queues/%d", row.ID)
	key := uuid.New()
	st := s.openDashboard(s.host, row.ID)
	var shown strings.Builder
	shown.WriteString(st.expect(live.TypeSnapshot).data)

	res := s.doAs(host, http.MethodPost, queuePath+"/tickets", key.String(), map[string]any{"display_name": "Karim"})
	if res.status != http.StatusCreated {
		t.Fatalf("walk-in status = %d, body %s", res.status, res.body)
	}
	if strings.Contains(string(res.body), key.String()) {
		t.Error("the walk-in answer contains the key")
	}
	var added walkInResponse
	res.json(t, &added)
	token := strings.TrimPrefix(added.StatusURL, testAppURL+"/t/")
	view := st.expect(live.TypeView).data
	if !strings.Contains(view, "Karim") {
		t.Fatalf("stream view lacks the ticket: %s", view)
	}
	shown.WriteString(view)

	ticketPath := fmt.Sprintf("%s/tickets/%d", queuePath, added.Ticket.ID)
	res = s.doAs(host, http.MethodGet, ticketPath+"/link", "", nil)
	if res.status != http.StatusOK || !strings.Contains(string(res.body), token) || strings.Contains(string(res.body), key.String()) {
		t.Fatalf("link status = %d, body %s", res.status, res.body)
	}
	if cc := res.header.Get("Cache-Control"); strings.Contains(cc, "public") {
		t.Errorf("Cache-Control = %q", cc)
	}
	for _, path := range []string{queuePath, queuePath + "/tickets", ticketPath, queuePath + "/dashboard"} {
		res := s.doAs(host, http.MethodGet, path, "", nil)
		if res.status != http.StatusOK {
			t.Fatalf("%s status = %d, body %s", path, res.status, res.body)
		}
		shown.Write(res.body)
	}
	if s.logs.Len() == 0 {
		t.Fatal("no log entries captured")
	}
	for _, entry := range s.logs.All() {
		shown.WriteString(entry.Message + fmt.Sprint(entry.ContextMap()))
	}
	var events json.RawMessage
	if err := s.pool.QueryRow(context.Background(), `SELECT jsonb_agg(to_jsonb(e)) FROM queue_event e`).Scan(&events); err != nil {
		t.Fatal(err)
	}
	shown.Write(events)
	for name, secret := range map[string]string{"token": token, "key": key.String()} {
		if strings.Contains(shown.String(), secret) {
			t.Errorf("the %s appears in a view, a log entry or an event", name)
		}
	}
}

func TestTicketLinkNotInHistory(t *testing.T) {
	e := newMemberEnv(t)
	key := uuid.NewString()
	res := e.walkIn(e.staff, e.q.ID, key, map[string]any{"display_name": "Karim"})
	var added walkInResponse
	res.json(t, &added)
	e.linkURL(e.staff, added.Ticket.ID)
	e.done(e.act(e.staff, actRemove, added.Ticket.ID, nil))
	for _, path := range []string{"", fmt.Sprintf("/%d", added.Ticket.ID), ".csv"} {
		res := e.historyGet(e.host, path, nil)
		if res.status != http.StatusOK || !strings.Contains(string(res.body), "Karim") {
			t.Fatalf("history%s status = %d, body %s", path, res.status, res.body)
		}
		for _, secret := range []string{e.tokenOf(added.StatusURL), key} {
			if strings.Contains(string(res.body), secret) {
				t.Errorf("history%s contains the token or the key", path)
			}
		}
	}
}
