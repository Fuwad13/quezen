package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/google/uuid"
)

const testExpiresHeader = "X-Test-Expires"

func withTestExpiry(inner func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return inner(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if raw := r.Header.Get(testExpiresHeader); raw != "" {
				p, _ := auth.PrincipalFromContext(r.Context())
				p.AccessExpiresAt, _ = time.Parse(time.RFC3339Nano, raw)
				r = r.WithContext(auth.ContextWithPrincipal(r.Context(), p))
			}
			next.ServeHTTP(w, r)
		}))
	}
}

func signedIn(u *repo.AppUser, expires time.Time) http.Header {
	h := http.Header{}
	if u != nil {
		h.Set(testUserHeader, u.ID.String())
	}
	if !expires.IsZero() {
		h.Set(testExpiresHeader, expires.Format(time.RFC3339Nano))
	}
	return h
}

func (s *streamEnv) addMember(queueID int64, u *repo.AppUser, role string) {
	s.t.Helper()
	if _, err := s.pool.Exec(context.Background(), `INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, $3)`, queueID, u.ID, role); err != nil {
		s.t.Fatal(err)
	}
}

func (s *streamEnv) openDashboard(u *repo.AppUser, queueID int64) *stream {
	s.t.Helper()
	return s.openWith(fmt.Sprintf("/queues/%d/stream", queueID), signedIn(u, time.Time{}))
}

func (s *streamEnv) getDashboard(u *repo.AppUser, queueID int64) dashboard {
	s.t.Helper()
	res := s.doAs(caller{user: u}, http.MethodGet, fmt.Sprintf("/queues/%d/dashboard", queueID), "", nil)
	if res.status != http.StatusOK {
		s.t.Fatalf("dashboard status = %d, body %s", res.status, res.body)
	}
	var out dashboard
	res.json(s.t, &out)
	return out
}

func (s *streamEnv) getMine(u *repo.AppUser, ref string) joinerTicket {
	s.t.Helper()
	res := s.doAs(caller{user: u}, http.MethodGet, "/me/tickets/"+ref, "", nil)
	if res.status != http.StatusOK {
		s.t.Fatalf("my ticket status = %d, body %s", res.status, res.body)
	}
	var out joinerTicket
	res.json(s.t, &out)
	return out
}

func (s *streamEnv) removeMember(by, who *repo.AppUser, queueID int64) {
	s.t.Helper()
	res := s.doAs(caller{user: by}, http.MethodDelete, fmt.Sprintf("/queues/%d/members/%s", queueID, who.ID), uuid.NewString(), nil)
	if res.status != http.StatusNoContent {
		s.t.Fatalf("remove member status = %d, body %s", res.status, res.body)
	}
}

func dashboardOf(t *testing.T, e sse) dashboardEvent {
	t.Helper()
	var out dashboardEvent
	if err := json.Unmarshal([]byte(e.data), &out); err != nil {
		t.Fatalf("decode %q: %v", e.data, err)
	}
	if e.event != live.TypeEnd && strconv.FormatInt(out.Version, 10) != e.id {
		t.Fatalf("id = %s, version = %d", e.id, out.Version)
	}
	return out
}

func sameDashboard(t *testing.T, got, want dashboard) {
	t.Helper()
	got.ServerTime, want.ServerTime = time.Time{}, time.Time{}
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) {
		t.Fatalf("stream dashboard\n%s\nwant GET\n%s", g, w)
	}
}

func (st *stream) expectEnd(reason string) {
	st.t.Helper()
	if e := dashboardOf(st.t, st.expect(live.TypeEnd)); e.End == nil || e.End.Reason != reason {
		st.t.Fatalf("end = %+v, want %s", e.End, reason)
	}
	st.expectClosed()
}

func phoneOf(t *testing.T, d dashboard) *phoneView {
	t.Helper()
	for _, tk := range d.Tickets {
		if tk.Phone != nil {
			return tk.Phone
		}
	}
	t.Fatal("no ticket with a phone")
	return nil
}

func TestDashboardStreamMatchesGetPerCaller(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	staff := s.user("Staff")
	s.addMember(row.ID, staff, "staff")
	s.seat(row.ID, staff.ID)
	ana := s.joined(row.Slug, "Ana").Token
	if _, err := s.pool.Exec(context.Background(), `UPDATE ticket SET phone = '+8801712345678', link_token_hash = $2 WHERE token_hash = $1`, hashToken(ana), hashToken("link")); err != nil {
		t.Fatal(err)
	}

	host := s.openDashboard(s.host, row.ID)
	staffStream := s.openDashboard(staff, row.ID)
	hostSnap := dashboardOf(t, host.expect(live.TypeSnapshot))
	sameDashboard(t, *hostSnap.View, s.getDashboard(s.host, row.ID))
	staffSnap := dashboardOf(t, staffStream.expect(live.TypeSnapshot))
	sameDashboard(t, *staffSnap.View, s.getDashboard(staff, row.ID))
	if p := phoneOf(t, *hostSnap.View); p.Full == nil || *p.Full != "+8801712345678" {
		t.Fatalf("host stream phone = %+v", p)
	}
	if p := phoneOf(t, *staffSnap.View); p.Full == nil || *p.Full != "+8801712345678" || p.Last3 != "678" {
		t.Fatalf("staff stream phone = %+v", p)
	}
	time.Sleep(100 * time.Millisecond)
	s.bases.Store(0)

	changes := []func() int64{
		func() int64 { return s.joined(row.Slug, "Late").Version },
		func() int64 {
			res := s.doAs(caller{user: staff}, http.MethodPost, fmt.Sprintf("/queues/%d/call-next", row.ID), uuid.NewString(), nil)
			if res.status != http.StatusOK {
				t.Fatalf("call-next status = %d, body %s", res.status, res.body)
			}
			return s.queueVersion(row.ID)
		},
	}
	for i, change := range changes {
		at := time.Now()
		version := change()
		for _, c := range []struct {
			st *stream
			u  *repo.AppUser
		}{{host, s.host}, {staffStream, staff}} {
			v := dashboardOf(t, c.st.expect(live.TypeView))
			if time.Since(at) > time.Second {
				t.Fatalf("view took %s", time.Since(at))
			}
			if v.Version != version {
				t.Fatalf("view version = %d, want %d", v.Version, version)
			}
			sameDashboard(t, *v.View, s.getDashboard(c.u, row.ID))
		}
		if n := s.bases.Load(); n != int64(i+1) {
			t.Fatalf("dashboard bases built = %d after %d changes with two streams, want one per change", n, i+1)
		}
	}
}

func TestDashboardStreamUndoIsTheCallersOwn(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	staff := s.user("Staff")
	s.addMember(row.ID, staff, "staff")
	ids := map[*repo.AppUser]int64{}
	for _, u := range []*repo.AppUser{staff, s.host} {
		s.joined(row.Slug, "Ana")
		tickets := s.getDashboard(s.host, row.ID).Tickets
		ids[u] = tickets[len(tickets)-1].ID
	}
	streams := map[*repo.AppUser]*stream{staff: s.openDashboard(staff, row.ID), s.host: s.openDashboard(s.host, row.ID)}
	for _, st := range streams {
		st.expect(live.TypeSnapshot)
	}
	want := map[*repo.AppUser]int64{}
	for _, actor := range []*repo.AppUser{staff, s.host} {
		res := s.doAs(caller{user: actor}, http.MethodPost, fmt.Sprintf("/queues/%d/tickets/%d/remove", row.ID, ids[actor]), uuid.NewString(), nil)
		if res.status != http.StatusOK {
			t.Fatalf("remove status = %d, body %s", res.status, res.body)
		}
		want[actor] = s.queueVersion(row.ID)
		for u, st := range streams {
			undo := dashboardOf(t, st.expect(live.TypeView)).View.Undo
			if v, ok := want[u]; ok != (undo != nil) || (ok && undo.Version != v) {
				t.Fatalf("stream undo = %+v, want version %d (offered %t)", undo, v, ok)
			}
		}
	}
	again := s.openDashboard(staff, row.ID)
	if undo := dashboardOf(t, again.expect(live.TypeSnapshot)).View.Undo; undo == nil || undo.Version != want[staff] {
		t.Fatalf("snapshot undo = %+v, want version %d", undo, want[staff])
	}
}

func TestMemberStreamsEndWhenTheTokenExpires(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	joiner := s.user("Joiner")
	ref := s.joinedAs(joiner, row.Slug).Ticket.Ref
	expires := time.Now().Add(700 * time.Millisecond)
	streams := []*stream{
		s.openWith(fmt.Sprintf("/queues/%d/stream", row.ID), signedIn(s.host, expires)),
		s.openWith("/me/tickets/"+ref+"/stream", signedIn(joiner, expires)),
	}
	for _, st := range streams {
		st.expect(live.TypeSnapshot)
	}
	for _, st := range streams {
		st.expectEnd(live.ReasonTokenExpired)
		if time.Now().Before(expires) {
			t.Fatal("stream ended before the token expired")
		}
	}
}

func TestDashboardStreamEndsWhenAccessIsRevoked(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	removed, leaving := s.user("Removed"), s.user("Leaving")
	s.addMember(row.ID, removed, "staff")
	s.addMember(row.ID, leaving, "manager")
	host := s.openDashboard(s.host, row.ID)
	gone := s.openDashboard(removed, row.ID)
	left := s.openDashboard(leaving, row.ID)
	for _, st := range []*stream{host, gone, left} {
		st.expect(live.TypeSnapshot)
	}

	s.removeMember(s.host, removed, row.ID)
	gone.expectEnd(live.ReasonAccessRevoked)
	host.expect(live.TypeView)
	left.expect(live.TypeView)

	s.removeMember(leaving, leaving, row.ID)
	left.expectEnd(live.ReasonAccessRevoked)
	host.expect(live.TypeView)
	host.quiet(100 * time.Millisecond)
}

func TestDashboardStreamEndsWhenTheQueueIsDeleted(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	st := s.openDashboard(s.host, row.ID)
	st.expect(live.TypeSnapshot)
	s.deleteQueue(row.ID)
	st.expectEnd(live.ReasonQueueDeleted)
	if resp := s.getWith(fmt.Sprintf("/queues/%d/stream", row.ID), signedIn(s.host, time.Time{})); resp.StatusCode != http.StatusNotFound || problemCode(t, resp) != "not_found" {
		t.Fatalf("deleted queue status = %d", resp.StatusCode)
	}
}

func TestDashboardStreamOpenErrors(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	stranger := s.user("Stranger")
	tests := []struct {
		name   string
		path   string
		user   *repo.AppUser
		status int
		code   string
	}{
		{"signed out", fmt.Sprintf("/queues/%d/stream", row.ID), nil, http.StatusUnauthorized, "unauthenticated"},
		{"not a member", fmt.Sprintf("/queues/%d/stream", row.ID), stranger, http.StatusNotFound, "not_found"},
		{"unknown queue", fmt.Sprintf("/queues/%d/stream", row.ID+1000), s.host, http.StatusNotFound, "not_found"},
		{"bad id", "/queues/abc/stream", s.host, http.StatusNotFound, "not_found"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := s.getWith(tc.path, signedIn(tc.user, time.Time{}))
			if resp.StatusCode != tc.status || problemCode(t, resp) != tc.code {
				t.Fatalf("status = %d, want %d %s", resp.StatusCode, tc.status, tc.code)
			}
		})
	}
}

func TestMyTicketStreamMatchesGetAndEnds(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	owner := s.user("Owner")
	ref := s.joinedAs(owner, row.Slug).Ticket.Ref
	st := s.openWith("/me/tickets/"+ref+"/stream", signedIn(owner, time.Time{}))
	sameTicket(t, *joinerOf(t, st.expect(live.TypeSnapshot)).View, s.getMine(owner, ref))

	at := time.Now()
	s.joined(row.Slug, "Late")
	v := joinerOf(t, st.expect(live.TypeView))
	if time.Since(at) > time.Second {
		t.Fatalf("view took %s", time.Since(at))
	}
	sameTicket(t, *v.View, s.getMine(owner, ref))

	if res := s.leaveMine(owner, ref); res.status != http.StatusOK {
		t.Fatalf("leave status = %d, body %s", res.status, res.body)
	}
	final := joinerOf(t, st.expect(live.TypeView))
	if final.View.Ticket.State != stateLeft {
		t.Fatalf("final state = %s, want left", final.View.Ticket.State)
	}
	end := joinerOf(t, st.expect(live.TypeEnd))
	if end.End == nil || end.End.Reason != live.ReasonTicketEnded || end.Version != final.Version {
		t.Fatalf("end = %+v", end)
	}
	st.expectClosed()

	again := s.openWith("/me/tickets/"+ref+"/stream", signedIn(owner, time.Time{}))
	if snap := joinerOf(t, again.expect(live.TypeSnapshot)); snap.View.Ticket.State != stateLeft {
		t.Fatalf("snapshot state = %s", snap.View.Ticket.State)
	}
	again.expectEnd(live.ReasonTicketEnded)
}

func TestMyTicketStreamOpenErrors(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	owner, other := s.user("Owner"), s.user("Other")
	ref := s.joinedAs(owner, row.Slug).Ticket.Ref
	gone := s.queue(0)
	goneRef := s.joinedAs(owner, gone.Slug).Ticket.Ref
	if _, err := s.pool.Exec(context.Background(), `UPDATE queue SET state = 'closed', deleted_at = now() WHERE id = $1`, gone.ID); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		ref    string
		user   *repo.AppUser
		status int
		code   string
	}{
		{"signed out", ref, nil, http.StatusUnauthorized, "unauthenticated"},
		{"another user's ref", ref, other, http.StatusNotFound, "not_found"},
		{"malformed ref", "short", owner, http.StatusNotFound, "not_found"},
		{"deleted queue", goneRef, owner, http.StatusGone, "queue_deleted"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := s.getWith("/me/tickets/"+tc.ref+"/stream", signedIn(tc.user, time.Time{}))
			if resp.StatusCode != tc.status || problemCode(t, resp) != tc.code {
				t.Fatalf("status = %d, want %d %s", resp.StatusCode, tc.status, tc.code)
			}
		})
	}
}

func TestMemberStreamRoutesCoexist(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	ref := s.joinedAs(s.host, row.Slug).Ticket.Ref
	for _, tc := range []struct {
		path, contentType string
	}{
		{fmt.Sprintf("/queues/%d", row.ID), "application/json"},
		{fmt.Sprintf("/queues/%d/dashboard", row.ID), "application/json"},
		{fmt.Sprintf("/queues/%d/stream", row.ID), "text/event-stream"},
		{"/me/tickets/" + ref, "application/json"},
		{"/me/tickets/" + ref + "/stream", "text/event-stream"},
		{"/me/tickets", "application/json"},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.srv.URL+"/api/v1"+tc.path, nil)
		req.Header = signedIn(s.host, time.Time{})
		resp, err := s.srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), tc.contentType) {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
			t.Fatalf("%s: status %d, type %s, body %s", tc.path, resp.StatusCode, resp.Header.Get("Content-Type"), body)
		}
		cancel()
		_ = resp.Body.Close()
	}
}

func TestMemberStreamsEndOnShutdown(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	ref := s.joinedAs(s.host, row.Slug).Ticket.Ref
	dash := s.openDashboard(s.host, row.ID)
	mine := s.openWith("/me/tickets/"+ref+"/stream", signedIn(s.host, time.Time{}))
	dash.expect(live.TypeSnapshot)
	mine.expect(live.TypeSnapshot)
	s.stopHub()
	dash.expectEnd(live.ReasonServerShutdown)
	mine.expectEnd(live.ReasonServerShutdown)
}

func TestDashboardStreamEndsWhenTheRoleLosesQueueView(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	staff := s.user("Staff")
	s.addMember(row.ID, staff, "staff")
	host := s.openDashboard(s.host, row.ID)
	st := s.openDashboard(staff, row.ID)
	host.expect(live.TypeSnapshot)
	st.expect(live.TypeSnapshot)
	if _, err := s.pool.Exec(context.Background(), `DELETE FROM role_permission WHERE role = 'staff' AND permission = 'queue.view'`); err != nil {
		t.Fatal(err)
	}
	s.joined(row.Slug, "Late")
	st.expectEnd(live.ReasonAccessRevoked)
	host.expect(live.TypeView)
}

func TestSignedInStreamsEndWhenAccountIsDisabled(t *testing.T) {
	s := newStreamEnv(t, nil)
	s.sh.streamer.Ping = 50 * time.Millisecond
	row := s.hostedQueue()
	ref := s.joinedAs(s.host, row.Slug).Ticket.Ref
	board := s.openDashboard(s.host, row.ID)
	mine := s.openWith("/me/tickets/"+ref+"/stream", signedIn(s.host, time.Time{}))
	board.expect(live.TypeSnapshot)
	mine.expect(live.TypeSnapshot)
	if _, err := s.pool.Exec(context.Background(), `UPDATE app_user SET status = 'disabled' WHERE id = $1`, s.host.ID); err != nil {
		t.Fatal(err)
	}
	board.expectEnd(live.ReasonSessionEnded)
	mine.expectEnd(live.ReasonSessionEnded)
}
