package ticket

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
)

func (s *streamEnv) command(queueID int64, token, action string, body any) {
	s.t.Helper()
	path := fmt.Sprintf("/queues/%d/tickets/%d/%s", queueID, s.ticketID(token), action)
	if res := s.doAs(caller{user: s.host}, http.MethodPost, path, uuid.NewString(), body); res.status != http.StatusOK {
		s.t.Fatalf("%s status = %d, body %s", action, res.status, res.body)
	}
}

func (s *streamEnv) guests(row repo.Queue, n int) []joinResponse {
	s.t.Helper()
	out := make([]joinResponse, n)
	for i := range out {
		out[i] = s.joined(row.Slug, fmt.Sprintf("Secret Guest %d", i+1))
	}
	return out
}

func (s *streamEnv) wantRail(slug, token string, serving int32, front ...int32) {
	s.t.Helper()
	pub, view := s.public(slug), s.view(token).Queue
	if num(pub.ServingNumber) != serving || num(view.ServingNumber) != serving {
		s.t.Errorf("serving: public %d, ticket %d, want %d", num(pub.ServingNumber), num(view.ServingNumber), serving)
	}
	if !slices.Equal(pub.FrontNumbers, front) || !slices.Equal(view.FrontNumbers, front) {
		s.t.Errorf("front: public %v, ticket %v, want %v", pub.FrontNumbers, view.FrontNumbers, front)
	}
}

func TestRailNumbersOnAnEmptyQueue(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	body := string(s.do(http.MethodGet, "/public/queues/"+row.Slug, "", nil).body)
	for _, want := range []string{`"serving_number":null`, `"front_numbers":[]`, `"next_number":1`} {
		if !strings.Contains(body, want) {
			t.Errorf("public view %s lacks %s", body, want)
		}
	}
	j := s.joined(row.Slug, "Ana")
	if j.Queue.ServingNumber != nil || !slices.Equal(j.Queue.FrontNumbers, []int32{1}) {
		t.Errorf("join queue = %+v", j.Queue)
	}
	if n := s.public(row.Slug).NextNumber; n != 2 {
		t.Errorf("next_number after a join = %d, want 2", n)
	}
	s.leave(j.Token)
	body = string(s.ticket(j.Token).body)
	for _, want := range []string{`"serving_number":null`, `"front_numbers":[]`} {
		if !strings.Contains(body, want) {
			t.Errorf("ticket view %s lacks %s", body, want)
		}
	}
	if n := s.public(row.Slug).NextNumber; n != 2 {
		t.Errorf("next_number after a leave = %d, want 2", n)
	}
}

func TestServingNumberIsTheLatestCall(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	g := s.guests(row, 4)
	watcher := g[3].Token
	s.wantRail(row.Slug, watcher, -1, 1, 2, 3, 4)
	s.command(row.ID, g[1].Token, "call", nil)
	s.wantRail(row.Slug, watcher, 2, 1, 3, 4)
	s.command(row.ID, g[0].Token, "call", nil)
	s.wantRail(row.Slug, watcher, 1, 3, 4)
	s.command(row.ID, g[0].Token, "serve", nil)
	s.wantRail(row.Slug, watcher, 2, 3, 4)
	s.command(row.ID, g[1].Token, "serve", nil)
	s.wantRail(row.Slug, watcher, -1, 3, 4)
}

func TestFrontNumbersFollowQueueOrder(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	g := s.guests(row, 11)
	last := g[10].Token
	s.wantRail(row.Slug, last, -1, 1, 2, 3, 4, 5, 6, 7)
	s.command(row.ID, g[0].Token, "move-back", map[string]any{"mode": "places", "places": 2})
	s.wantRail(row.Slug, last, -1, 2, 3, 1, 4, 5, 6, 7)
	s.leave(g[1].Token)
	s.command(row.ID, g[3].Token, "remove", nil)
	s.wantRail(row.Slug, last, -1, 3, 1, 5, 6, 7, 8, 9)
}

func TestStreamsCarryRailNumbers(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	g := s.guests(row, 9)
	owner := s.user("Owner")
	ref := s.joinedAs(owner, row.Slug).Ticket.Ref
	watcher := g[8].Token

	pub := s.open("/public/queues/" + row.Slug + "/stream")
	tick := s.open("/tickets/" + watcher + "/stream")
	mine := s.openWith("/me/tickets/"+ref+"/stream", signedIn(owner, time.Time{}))
	check := func(kind string, serving int32, front ...int32) {
		t.Helper()
		p := publicOf(t, pub.expect(kind)).View
		if mustJSON(t, *p) != mustJSON(t, s.public(row.Slug)) {
			t.Fatal("public stream differs from GET")
		}
		a, b := *joinerOf(t, tick.expect(kind)).View, *joinerOf(t, mine.expect(kind)).View
		sameTicket(t, a, s.view(watcher))
		sameTicket(t, b, s.getMine(owner, ref))
		if num(p.ServingNumber) != serving || !slices.Equal(p.FrontNumbers, front) || p.NextNumber != 11 {
			t.Errorf("public stream: serving %d front %v next %d", num(p.ServingNumber), p.FrontNumbers, p.NextNumber)
		}
		for _, v := range []joinerTicket{a, b} {
			if num(v.Queue.ServingNumber) != serving || !slices.Equal(v.Queue.FrontNumbers, front) {
				t.Errorf("ticket stream: serving %d front %v, want %d %v", num(v.Queue.ServingNumber), v.Queue.FrontNumbers, serving, front)
			}
		}
	}
	check(live.TypeSnapshot, -1, 1, 2, 3, 4, 5, 6, 7)
	s.command(row.ID, g[1].Token, "call", nil)
	check(live.TypeView, 2, 1, 3, 4, 5, 6, 7, 8)
	s.command(row.ID, g[0].Token, "call", nil)
	check(live.TypeView, 1, 3, 4, 5, 6, 7, 8, 9)
	s.command(row.ID, g[0].Token, "serve", nil)
	check(live.TypeView, 2, 3, 4, 5, 6, 7, 8, 9)
	s.command(row.ID, g[1].Token, "serve", nil)
	check(live.TypeView, -1, 3, 4, 5, 6, 7, 8, 9)
}

func TestRailNeverShowsOtherJoiners(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	g := s.guests(row, 3)
	if _, err := s.pool.Exec(context.Background(), `UPDATE ticket SET phone = '+8801712345678', link_token_hash = sha256(token_hash) WHERE queue_id = $1`, row.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(context.Background(), `UPDATE queue SET show_full_phone = true WHERE id = $1`, row.ID); err != nil {
		t.Fatal(err)
	}
	owner := s.user("Owner")
	joined := s.joinAs(owner, row.Slug, uuid.NewString(), map[string]any{})
	var own joinResponse
	joined.json(t, &own)

	pub := s.open("/public/queues/" + row.Slug + "/stream")
	tick := s.open("/tickets/" + own.Token + "/stream")
	mine := s.openWith("/me/tickets/"+own.Ticket.Ref+"/stream", signedIn(owner, time.Time{}))
	payloads := map[string]string{
		"join":            string(joined.body),
		"public snapshot": pub.expect(live.TypeSnapshot).data,
		"ticket snapshot": tick.expect(live.TypeSnapshot).data,
		"my snapshot":     mine.expect(live.TypeSnapshot).data,
	}
	s.command(row.ID, g[0].Token, "call", nil)
	payloads["public view"] = pub.expect(live.TypeView).data
	payloads["ticket view"] = tick.expect(live.TypeView).data
	payloads["my view"] = mine.expect(live.TypeView).data
	payloads["public GET"] = string(s.do(http.MethodGet, "/public/queues/"+row.Slug, "", nil).body)
	payloads["ticket GET"] = string(s.ticket(own.Token).body)
	payloads["my GET"] = string(s.doAs(caller{user: owner}, http.MethodGet, "/me/tickets/"+own.Ticket.Ref, "", nil).body)

	for name, body := range payloads {
		if !strings.Contains(body, `"front_numbers":[`) {
			t.Errorf("%s has no front_numbers: %s", name, body)
		}
		secrets := []string{"Secret Guest", "1712345678", `"phone":`}
		for _, other := range g {
			secrets = append(secrets, other.Token, other.Ticket.Ref)
		}
		for _, secret := range secrets {
			if strings.Contains(body, secret) {
				t.Errorf("%s shows %q: %s", name, secret, body)
			}
		}
	}
}
