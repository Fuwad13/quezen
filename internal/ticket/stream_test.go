package ticket

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	deletion "github.com/Fuwad13/quezen/internal/account"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type streamEnv struct {
	*env
	srv      *httptest.Server
	sh       *StreamHandler
	stopHub  context.CancelFunc
	host     *repo.AppUser
	publics  atomic.Int64
	snapshot atomic.Int64
	bases    atomic.Int64
}

func newStreamEnv(t *testing.T, limiter *ratelimiter.Limiter) *streamEnv {
	t.Helper()
	pool := pgtest.New(t)
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core).Sugar()
	svc := NewService(postgresql.NewStore(pool), testAppURL+"/", testSecret()).WithWebPush(true)
	h := NewHandler(svc, logger, nil).WithAuth(fakeAuth(pool, false), fakeAuth(pool, true))
	qh := queue.NewHandler(queue.NewService(postgresql.NewStore(pool), testAppURL), fakeAuth(pool, true), httpx.NewValidator(), logger)

	hubCtx, stopHub := context.WithCancel(context.Background())
	hub := live.NewHub(hubCtx)
	listenCtx, stopListen := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { live.NewListener(pool.Config().ConnConfig, hub, logger).Run(listenCtx); close(stopped) }()

	s := &streamEnv{sh: NewStreamHandler(svc, hub, withTestExpiry(fakeAuth(pool, true)), logger), stopHub: stopHub}
	public, snapshot := s.sh.publicView, s.sh.snapshot
	s.sh.publicView = func(ctx context.Context, slug string) (publicQueue, error) {
		s.publics.Add(1)
		return public(ctx, slug)
	}
	s.sh.snapshot = func(ctx context.Context, queueID int64) (joinerSnapshot, error) {
		s.snapshot.Add(1)
		return snapshot(ctx, queueID)
	}
	base := s.sh.base
	s.sh.base = func(ctx context.Context, queueID int64) (dashboardBase, error) {
		s.bases.Add(1)
		return base(ctx, queueID)
	}
	mh := NewMemberHandler(svc, fakeAuth(pool, true), logger)
	members := member.NewHandler(member.NewService(postgresql.NewStore(pool)), fakeAuth(pool, true), httpx.NewValidator(), logger)
	counters := counter.NewHandler(counter.NewService(postgresql.NewStore(pool)), fakeAuth(pool, true), logger)

	accounts := deletion.NewHandler(deletion.NewService(postgresql.NewStore(pool)), fakeAuth(pool, true), func(http.ResponseWriter) {}, logger)

	r := chi.NewRouter()
	r.Use(httpx.RequestLogger(logger, ticketPath))
	r.Route("/api/v1", func(r chi.Router) {
		r.Group(func(r chi.Router) {
			h.Routes(r)
			qh.Routes(r)
			mh.Routes(r)
			members.Routes(r)
			counters.Routes(r)
			accounts.Routes(r)
		})
		r.Group(func(r chi.Router) {
			r.Use(httpx.RateLimit(limiter))
			s.sh.Routes(r)
		})
	})
	s.env = &env{t: t, pool: pool, router: r, logs: logs}
	s.srv = httptest.NewServer(r)
	t.Cleanup(func() {
		s.srv.CloseClientConnections()
		s.srv.Close()
		stopHub()
		stopListen()
		<-stopped
	})
	waitForListener(t, pool)
	s.host = s.user("Host")
	return s
}

func requestsRule(limit int) ratelimiter.Settings {
	return ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: limit, Window: time.Hour, Mode: ratelimiter.Enforce},
	}
}

func waitForListener(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for range 500 {
		var n int
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query = 'LISTEN queue_changed'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("listener never started")
}

func (s *streamEnv) hostedQueue() repo.Queue {
	s.t.Helper()
	row := s.queue(0)
	if _, err := s.pool.Exec(context.Background(), `INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, 'host')`, row.ID, s.host.ID); err != nil {
		s.t.Fatal(err)
	}
	s.seat(row.ID, s.host.ID)
	return row
}

func (s *streamEnv) deleteQueue(id int64) {
	s.t.Helper()
	res := s.doAs(caller{user: s.host}, http.MethodDelete, fmt.Sprintf("/queues/%d", id), uuid.NewString(), nil)
	if res.status != http.StatusNoContent {
		s.t.Fatalf("delete status = %d, body %s", res.status, res.body)
	}
}

type sse struct {
	id, event, data, comment string
}

type stream struct {
	t      *testing.T
	resp   *http.Response
	events chan sse
	closed chan struct{}
}

func (s *streamEnv) get(path string) *http.Response {
	s.t.Helper()
	return s.getWith(path, nil)
}

func (s *streamEnv) getWith(path string, header http.Header) *http.Response {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.t.Context(), http.MethodGet, s.srv.URL+"/api/v1"+path, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := s.srv.Client().Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func (s *streamEnv) open(path string) *stream {
	s.t.Helper()
	return s.openWith(path, nil)
}

func (s *streamEnv) openWith(path string, header http.Header) *stream {
	s.t.Helper()
	resp := s.getWith(path, header)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		s.t.Fatalf("open %s: status %d, body %s", path, resp.StatusCode, body)
	}
	st := &stream{t: s.t, resp: resp, events: make(chan sse, 1000), closed: make(chan struct{})}
	go func() {
		defer close(st.closed)
		r := bufio.NewReader(resp.Body)
		var e sse
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSuffix(line, "\n")
			switch {
			case line == "":
				if e != (sse{}) {
					st.events <- e
				}
				e = sse{}
			case strings.HasPrefix(line, ":"):
				e.comment = strings.TrimSpace(line[1:])
			case strings.HasPrefix(line, "id: "):
				e.id = line[4:]
			case strings.HasPrefix(line, "event: "):
				e.event = line[7:]
			case strings.HasPrefix(line, "data: "):
				e.data = line[6:]
			}
		}
	}()
	return st
}

func (st *stream) next() sse {
	st.t.Helper()
	select {
	case e := <-st.events:
		return e
	case <-time.After(3 * time.Second):
		st.t.Fatal("no stream event within 3 s")
		return sse{}
	}
}

func (st *stream) expect(kind string) sse {
	st.t.Helper()
	e := st.next()
	if e.event != kind {
		st.t.Fatalf("event = %q (%s), want %s", e.event, e.data, kind)
	}
	return e
}

func (st *stream) expectClosed() {
	st.t.Helper()
	select {
	case e := <-st.events:
		st.t.Fatalf("unexpected event %+v", e)
	case <-st.closed:
	case <-time.After(3 * time.Second):
		st.t.Fatal("stream still open")
	}
}

func (st *stream) quiet(d time.Duration) {
	st.t.Helper()
	select {
	case e := <-st.events:
		st.t.Fatalf("unexpected event %+v", e)
	case <-time.After(d):
	}
}

func publicOf(t *testing.T, e sse) publicQueueEvent {
	t.Helper()
	var out publicQueueEvent
	if err := json.Unmarshal([]byte(e.data), &out); err != nil {
		t.Fatalf("decode %q: %v", e.data, err)
	}
	if e.event != live.TypeEnd && strconv.FormatInt(out.Version, 10) != e.id {
		t.Fatalf("id = %s, version = %d", e.id, out.Version)
	}
	return out
}

func joinerOf(t *testing.T, e sse) joinerTicketEvent {
	t.Helper()
	var out joinerTicketEvent
	if err := json.Unmarshal([]byte(e.data), &out); err != nil {
		t.Fatalf("decode %q: %v", e.data, err)
	}
	if e.event != live.TypeEnd && strconv.FormatInt(out.Version, 10) != e.id {
		t.Fatalf("id = %s, version = %d", e.id, out.Version)
	}
	return out
}

func sameTicket(t *testing.T, got, want joinerTicket) {
	t.Helper()
	got.ServerTime, want.ServerTime = time.Time{}, time.Time{}
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) {
		t.Fatalf("stream view\n%s\nwant GET\n%s", g, w)
	}
}

var liveStreams = []string{"public", "ticket", "my_ticket", "dashboard"}

func metricSamples(t *testing.T) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	samples := map[string]float64{}
	for line := range strings.Lines(rec.Body.String()) {
		line = strings.TrimSpace(line)
		i := strings.LastIndexByte(line, ' ')
		if strings.HasPrefix(line, "#") || i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("bad metrics line %q: %v", line, err)
		}
		samples[line[:i]] = v
	}
	return samples
}

func openStreams(t *testing.T) map[string]float64 {
	t.Helper()
	open := map[string]float64{}
	for series, v := range metricSamples(t) {
		if rest, ok := strings.CutPrefix(series, `live_connections{stream="`); ok {
			open[strings.TrimSuffix(rest, `"}`)] = v
		}
	}
	if len(open) != len(liveStreams) {
		t.Fatalf("live_connections = %v, want one value for each of %v", open, liveStreams)
	}
	return open
}

type openStreamsAtStatus struct {
	*httptest.ResponseRecorder
	t    *testing.T
	open map[string]float64
}

func (w *openStreamsAtStatus) WriteHeader(status int) {
	w.open = openStreams(w.t)
	w.ResponseRecorder.WriteHeader(status)
}

func TestOpenStreamsAreCounted(t *testing.T) {
	s := newStreamEnv(t, nil)
	row, gone := s.hostedQueue(), s.hostedQueue()
	owner := s.user("Owner")
	ref, goneRef := s.joinedAs(owner, row.Slug).Ticket.Ref, s.joinedAs(owner, gone.Slug).Ticket.Ref
	token, goneToken := s.joined(row.Slug, "Ana").Token, s.joined(gone.Slug, "Ana").Token
	s.deleteQueue(gone.ID)
	host, joiner := signedIn(s.host, time.Time{}), signedIn(owner, time.Time{})

	tests := []struct {
		stream  string
		path    string
		header  http.Header
		missing string
		deleted string
	}{
		{"public", "/public/queues/" + row.Slug + "/stream", nil, "/public/queues/nosuchqueue1/stream", "/public/queues/" + gone.Slug + "/stream"},
		{"ticket", "/tickets/" + token + "/stream", nil, "/tickets/" + strings.Repeat("A", tokenLen) + "/stream", "/tickets/" + goneToken + "/stream"},
		{"my_ticket", "/me/tickets/" + ref + "/stream", joiner, "/me/tickets/short/stream", "/me/tickets/" + goneRef + "/stream"},
		{"dashboard", fmt.Sprintf("/queues/%d/stream", row.ID), host, fmt.Sprintf("/queues/%d/stream", row.ID+1000), ""},
	}
	for _, tt := range tests {
		t.Run(tt.stream, func(t *testing.T) {
			before := openStreams(t)
			st := s.openWith(tt.path, tt.header)
			st.expect(live.TypeSnapshot)
			want := maps.Clone(before)
			want[tt.stream]++
			if got := openStreams(t); !maps.Equal(got, want) {
				t.Fatalf("open streams = %v, want %v", got, want)
			}

			_ = st.resp.Body.Close()
			deadline := time.Now().Add(3 * time.Second)
			for !maps.Equal(openStreams(t), before) {
				if time.Now().After(deadline) {
					t.Fatalf("open streams = %v after the client left, want %v", openStreams(t), before)
				}
				time.Sleep(5 * time.Millisecond)
			}

			refused := func(path string, status int) {
				t.Helper()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1"+path, nil)
				maps.Copy(req.Header, tt.header)
				w := &openStreamsAtStatus{ResponseRecorder: httptest.NewRecorder(), t: t}
				s.router.ServeHTTP(w, req)
				if w.Code != status {
					t.Fatalf("%s status = %d, want %d", path, w.Code, status)
				}
				if !maps.Equal(w.open, before) {
					t.Fatalf("open streams = %v while answering %d, want %v", w.open, status, before)
				}
			}
			refused(tt.missing, http.StatusNotFound)
			if tt.deleted != "" {
				refused(tt.deleted, http.StatusGone)
			}
			s.sh.openTimeout = time.Nanosecond
			defer func() { s.sh.openTimeout = streamOpenTimeout }()
			refused(tt.path, http.StatusServiceUnavailable)
		})
	}
}

func TestPublicStreamFollowsChanges(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	first := s.joined(row.Slug, "Ana")
	s.joined(row.Slug, "Ben")

	st := s.open("/public/queues/" + row.Slug + "/stream")
	for k, want := range map[string]string{"Content-Type": "text/event-stream", "Cache-Control": "no-store", "X-Accel-Buffering": "no"} {
		if got := st.resp.Header.Get(k); got != want {
			t.Fatalf("%s = %q, want %q", k, got, want)
		}
	}
	snap := publicOf(t, st.expect(live.TypeSnapshot))
	if snap.View == nil || mustJSON(t, *snap.View) != mustJSON(t, s.public(row.Slug)) {
		t.Fatalf("snapshot %+v differs from GET", snap.View)
	}

	start := time.Now()
	s.joined(row.Slug, "Cy")
	v := publicOf(t, st.expect(live.TypeView))
	if time.Since(start) > time.Second || v.View.WaitingCount != 3 || v.Version != snap.Version+1 {
		t.Fatalf("view after join = %+v after %v", v.View, time.Since(start))
	}
	s.leave(first.Token)
	v = publicOf(t, st.expect(live.TypeView))
	if v.View.WaitingCount != 2 || v.Version != snap.Version+2 {
		t.Fatalf("view after leave = %+v", v.View)
	}
	if mustJSON(t, *v.View) != mustJSON(t, s.public(row.Slug)) {
		t.Fatal("view differs from GET")
	}
}

func TestPublicStreamCoalescesABurst(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	st := s.open("/public/queues/" + row.Slug + "/stream")
	snap := publicOf(t, st.expect(live.TypeSnapshot))
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.joined(row.Slug, fmt.Sprintf("Guest %d", i))
		}()
	}
	wg.Wait()
	views := 0
	for {
		v := publicOf(t, st.expect(live.TypeView))
		views++
		if v.Version == snap.Version+20 {
			break
		}
	}
	if views >= 20 {
		t.Fatalf("views = %d for a burst of 20 joins, want fewer", views)
	}
	st.quiet(300 * time.Millisecond)
}

func TestPublicStreamOpenErrors(t *testing.T) {
	s := newStreamEnv(t, testLimiter(t, nil, requestsRule(3)))
	resp := s.get("/public/queues/nosuchqueue1/stream")
	if resp.StatusCode != http.StatusNotFound || problemCode(t, resp) != "not_found" {
		t.Fatalf("unknown slug status = %d", resp.StatusCode)
	}
	row := s.hostedQueue()
	s.deleteQueue(row.ID)
	resp = s.get("/public/queues/" + row.Slug + "/stream")
	if resp.StatusCode != http.StatusGone || problemCode(t, resp) != "queue_deleted" {
		t.Fatalf("deleted queue status = %d", resp.StatusCode)
	}
	s.get("/public/queues/" + row.Slug + "/stream")
	resp = s.get("/public/queues/" + row.Slug + "/stream")
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" || problemCode(t, resp) != "rate_limited" {
		t.Fatalf("over the limit status = %d", resp.StatusCode)
	}
}

func problemCode(t *testing.T, resp *http.Response) string {
	t.Helper()
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var p httpx.Problem
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		t.Fatal(err)
	}
	return p.Code
}

func TestStreamsEndWhenTheQueueIsDeleted(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	j := s.joined(row.Slug, "Ana")
	pub := s.open("/public/queues/" + row.Slug + "/stream")
	pub.expect(live.TypeSnapshot)
	tick := s.open("/tickets/" + j.Token + "/stream")
	tick.expect(live.TypeSnapshot)

	s.deleteQueue(row.ID)
	version := s.queueVersion(row.ID)
	if e := publicOf(t, pub.expect(live.TypeEnd)); e.End == nil || e.End.Reason != live.ReasonQueueDeleted || e.Version != version || e.View != nil {
		t.Fatalf("public end = %+v, want queue_deleted at %d", e, version)
	}
	pub.expectClosed()
	if e := joinerOf(t, tick.expect(live.TypeEnd)); e.End == nil || e.End.Reason != live.ReasonQueueDeleted || e.Version != version {
		t.Fatalf("ticket end = %+v, want queue_deleted at %d", e, version)
	}
	tick.expectClosed()
}

func (s *streamEnv) deleteAccount(u *repo.AppUser) {
	s.t.Helper()
	res := s.doAs(caller{user: u}, http.MethodDelete, "/me", "", nil)
	if res.status != http.StatusNoContent {
		s.t.Fatalf("delete account status = %d, body %s", res.status, res.body)
	}
}

func TestStreamsEndWhenTheHostDeletesTheirAccount(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	staff, joiner := s.user("Staff"), s.user("Joiner")
	s.addMember(row.ID, staff, "staff")
	var joined joinResponse
	res := s.doAs(caller{user: joiner}, http.MethodPost, "/public/queues/"+row.Slug+"/tickets", uuid.NewString(), map[string]any{"display_name": "Joiner"})
	res.json(t, &joined)
	streams := map[string]*stream{
		"public":          s.open("/public/queues/" + row.Slug + "/stream"),
		"my ticket":       s.openWith("/me/tickets/"+joined.Ticket.Ref+"/stream", signedIn(joiner, time.Time{})),
		"staff dashboard": s.openDashboard(staff, row.ID),
		"host dashboard":  s.openDashboard(s.host, row.ID),
	}
	for i := range 20 {
		streams[fmt.Sprintf("ticket %d", i)] = s.open("/tickets/" + s.joined(row.Slug, "Guest").Token + "/stream")
	}
	time.Sleep(300 * time.Millisecond)
	s.snapshot.Store(0)

	s.deleteAccount(s.host)
	for name, st := range streams {
		for {
			e := st.next()
			if e.event != live.TypeEnd {
				continue
			}
			if got := dashboardOf(t, e).End.Reason; got != live.ReasonQueueDeleted {
				t.Fatalf("%s ended with %s, want queue_deleted", name, got)
			}
			break
		}
		st.expectClosed()
	}
	if n := s.logs.FilterMessage("stream rebuild failed").Len(); n != 0 {
		t.Fatalf("failed rebuilds logged = %d", n)
	}
	if n := s.snapshot.Load(); n > 5 {
		t.Fatalf("joiner rebuilds = %d for 21 ticket streams, want them shared", n)
	}
}

func TestStreamsWhenAMemberDeletesTheirAccount(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	staff := s.user("Staff")
	s.addMember(row.ID, staff, "staff")
	theirs, hosts := s.openDashboard(staff, row.ID), s.openDashboard(s.host, row.ID)
	theirs.expect(live.TypeSnapshot)
	before := dashboardOf(t, hosts.expect(live.TypeSnapshot)).Version

	s.deleteAccount(staff)
	theirs.expectEnd(live.ReasonAccessRevoked)
	if v := dashboardOf(t, hosts.expect(live.TypeView)).Version; v != before+1 {
		t.Fatalf("host's dashboard version = %d, want %d", v, before+1)
	}
}

func TestCommandsWaitingOnAQueueThatIsRemoved(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       func(slug, token string) string
		body       any
		wantStatus int
		wantCode   string
	}{
		{"join", http.MethodPost, func(slug, _ string) string { return "/public/queues/" + slug + "/tickets" }, map[string]any{"display_name": "Late"}, http.StatusGone, "queue_deleted"},
		{"leave", http.MethodPost, func(_, token string) string { return "/tickets/" + token + "/leave" }, nil, http.StatusNotFound, "not_found"},
		{"notifications", http.MethodPatch, func(_, token string) string { return "/tickets/" + token }, map[string]any{"notifications_on": false}, http.StatusNotFound, "not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newStreamEnv(t, nil)
			row := s.queue(0)
			path := tt.path(row.Slug, s.joined(row.Slug, "Early").Token)
			tx, err := s.pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			if _, err := tx.Exec(t.Context(), "DELETE FROM queue WHERE id = $1", row.ID); err != nil {
				t.Fatal(err)
			}
			done := make(chan result, 1)
			go func() {
				done <- s.doAs(caller{}, tt.method, path, uuid.NewString(), tt.body)
			}()
			for n := 0; n == 0; time.Sleep(time.Millisecond) {
				if err := s.pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&n); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(t.Context()); err != nil {
				t.Fatal(err)
			}
			if res := <-done; res.status != tt.wantStatus || res.problem(t).Code != tt.wantCode {
				t.Fatalf("%s = %d %s, want %d %s", tt.name, res.status, res.body, tt.wantStatus, tt.wantCode)
			}
		})
	}
}

func TestTicketStreamMatchesGetAndEnds(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	tokens := make([]string, 5)
	for i := range tokens {
		tokens[i] = s.joined(row.Slug, fmt.Sprintf("Guest %d", i)).Token
	}
	s.setTicket(tokens[1], stateCalled)

	streams := make([]*stream, len(tokens))
	for i, token := range tokens {
		streams[i] = s.open("/tickets/" + token + "/stream")
		snap := joinerOf(t, streams[i].expect(live.TypeSnapshot))
		sameTicket(t, *snap.View, s.view(token))
		if !snap.View.Queue.Channels.WebPush {
			t.Fatal("snapshot does not report web push")
		}
	}

	s.joined(row.Slug, "Late")
	for i, token := range tokens {
		v := joinerOf(t, streams[i].expect(live.TypeView))
		sameTicket(t, *v.View, s.view(token))
		if !v.View.Queue.Channels.WebPush {
			t.Fatal("rebuilt view does not report web push")
		}
	}
	if p := s.view(tokens[4]).Ticket.Position; p == nil || *p != 4 {
		t.Fatalf("last position = %v, want 4", p)
	}

	s.leave(tokens[0])
	final := joinerOf(t, streams[0].expect(live.TypeView))
	if final.View.Ticket.State != stateLeft {
		t.Fatalf("final view state = %s, want left", final.View.Ticket.State)
	}
	end := joinerOf(t, streams[0].expect(live.TypeEnd))
	if end.End == nil || end.End.Reason != live.ReasonTicketEnded || end.Version != final.Version {
		t.Fatalf("end = %+v", end)
	}
	streams[0].expectClosed()

	v := joinerOf(t, streams[4].expect(live.TypeView))
	if *v.View.Ticket.Position != 3 || *v.View.Ticket.PeopleAhead != 2 {
		t.Fatalf("position after someone ahead left = %d", *v.View.Ticket.Position)
	}
	sameTicket(t, *v.View, s.view(tokens[4]))
}

func TestTicketStreamOnAnEndedTicket(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	j := s.joined(row.Slug, "Ana")
	s.setTicket(j.Token, "served")
	st := s.open("/tickets/" + j.Token + "/stream")
	snap := joinerOf(t, st.expect(live.TypeSnapshot))
	if snap.View.Ticket.State != "served" {
		t.Fatalf("snapshot state = %s", snap.View.Ticket.State)
	}
	if e := joinerOf(t, st.expect(live.TypeEnd)); e.End.Reason != live.ReasonTicketEnded || e.Version != snap.Version {
		t.Fatalf("end = %+v", e)
	}
	st.expectClosed()
}

func TestTicketStreamOpenErrors(t *testing.T) {
	s := newStreamEnv(t, testLimiter(t, nil, requestsRule(4)))
	for _, token := range []string{"short", strings.Repeat("A", tokenLen)} {
		resp := s.get("/tickets/" + token + "/stream")
		if resp.StatusCode != http.StatusNotFound || problemCode(t, resp) != "not_found" {
			t.Fatalf("token %q status = %d", token, resp.StatusCode)
		}
	}
	row := s.hostedQueue()
	j := s.joined(row.Slug, "Ana")
	s.deleteQueue(row.ID)
	resp := s.get("/tickets/" + j.Token + "/stream")
	if resp.StatusCode != http.StatusGone || problemCode(t, resp) != "queue_deleted" {
		t.Fatalf("deleted queue status = %d", resp.StatusCode)
	}
	s.get("/tickets/" + j.Token + "/stream")
	resp = s.get("/tickets/" + j.Token + "/stream")
	if resp.StatusCode != http.StatusTooManyRequests || problemCode(t, resp) != "rate_limited" {
		t.Fatalf("over the limit status = %d", resp.StatusCode)
	}
}

func TestStreamOpenFailures(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	j := s.joined(row.Slug, "Ana")
	paths := []string{"/public/queues/" + row.Slug + "/stream", "/tickets/" + j.Token + "/stream"}

	s.sh.openTimeout = time.Nanosecond
	for _, p := range paths {
		resp := s.get(p)
		if resp.StatusCode != http.StatusServiceUnavailable || problemCode(t, resp) != "timeout" {
			t.Fatalf("%s with an expired open deadline: status %d", p, resp.StatusCode)
		}
	}

	s.sh.openTimeout = streamOpenTimeout
	s.sh.publicView = func(context.Context, string) (publicQueue, error) { return publicQueue{}, errors.New("boom") }
	s.sh.ticketView = func(context.Context, string) (joinerTicket, error) { return joinerTicket{}, errors.New("boom") }
	for _, p := range paths {
		resp := s.get(p)
		if resp.StatusCode != http.StatusInternalServerError || problemCode(t, resp) != "internal_error" {
			t.Fatalf("%s with a failing view: status %d", p, resp.StatusCode)
		}
	}
}

func TestStreamRebuildsAreSharedPerQueue(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	var streams []*stream
	for i := range 30 {
		token := s.joined(row.Slug, fmt.Sprintf("Guest %d", i)).Token
		st := s.open("/tickets/" + token + "/stream")
		st.expect(live.TypeSnapshot)
		streams = append(streams, st)
	}
	var publics []*stream
	for range 5 {
		st := s.open("/public/queues/" + row.Slug + "/stream")
		st.expect(live.TypeSnapshot)
		publics = append(publics, st)
	}
	time.Sleep(200 * time.Millisecond)
	s.publics.Store(0)
	s.snapshot.Store(0)

	final := s.joined(row.Slug, "Late").Version
	for _, st := range append(streams, publics...) {
		for {
			var version int64
			e := st.expect(live.TypeView)
			if err := json.Unmarshal([]byte(e.data), &struct {
				Version *int64 `json:"version"`
			}{&version}); err != nil {
				t.Fatal(err)
			}
			if version == final {
				break
			}
		}
	}
	if n := s.snapshot.Load(); n != 1 {
		t.Fatalf("joiner rebuilds = %d for 30 ticket streams, want 1", n)
	}
	if n := s.publics.Load(); n != 1 {
		t.Fatalf("public rebuilds = %d for 5 public streams, want 1", n)
	}
}

func TestStreamOpenedDuringARebuildSeesTheNextChange(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	started, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	var once sync.Once
	snapshot := s.sh.snapshot
	s.sh.snapshot = func(ctx context.Context, queueID int64) (joinerSnapshot, error) {
		snap, err := snapshot(ctx, queueID)
		once.Do(func() {
			close(started)
			<-release
		})
		return snap, err
	}
	ana, ben := s.joined(row.Slug, "Ana").Token, s.joined(row.Slug, "Ben").Token
	time.Sleep(200 * time.Millisecond)

	first := s.open("/tickets/" + ana + "/stream")
	first.expect(live.TypeSnapshot)
	before := s.joined(row.Slug, "Cy").Version
	<-started

	second := s.open("/tickets/" + ben + "/stream")
	if v := joinerOf(t, second.expect(live.TypeSnapshot)).Version; v != before {
		t.Fatalf("snapshot version = %d, want %d", v, before)
	}
	latest := s.joined(row.Slug, "Dee").Version
	time.Sleep(300 * time.Millisecond)
	finish()

	if v := joinerOf(t, second.expect(live.TypeView)).Version; v != latest {
		t.Fatalf("second stream version = %d, want %d", v, latest)
	}
	for {
		if v := joinerOf(t, first.expect(live.TypeView)).Version; v == latest {
			break
		}
	}
}

func TestStreamResyncShowsMissedChanges(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.hostedQueue()
	token := s.joined(row.Slug, "Ana").Token
	time.Sleep(200 * time.Millisecond)

	streams := map[string]*stream{
		"public":    s.open("/public/queues/" + row.Slug + "/stream"),
		"ticket":    s.open("/tickets/" + token + "/stream"),
		"dashboard": s.openDashboard(s.host, row.ID),
	}
	version := func(e sse) int64 {
		t.Helper()
		v, err := strconv.ParseInt(e.id, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, st := range streams {
		st.expect(live.TypeSnapshot)
	}
	seen := s.joined(row.Slug, "Ben").Version
	for name, st := range streams {
		if v := version(st.expect(live.TypeView)); v != seen {
			t.Fatalf("%s version = %d, want %d", name, v, seen)
		}
	}

	if _, err := s.pool.Exec(t.Context(), "UPDATE queue SET version = version + 1 WHERE id = $1", row.ID); err != nil {
		t.Fatal(err)
	}
	s.sh.b.Resync()
	for name, st := range streams {
		if v := version(st.expect(live.TypeView)); v != seen+1 {
			t.Fatalf("%s version after a resync = %d, want %d", name, v, seen+1)
		}
	}
}

func TestStreamsEndOnShutdown(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	j := s.joined(row.Slug, "Ana")
	pub := s.open("/public/queues/" + row.Slug + "/stream")
	pub.expect(live.TypeSnapshot)
	tick := s.open("/tickets/" + j.Token + "/stream")
	tick.expect(live.TypeSnapshot)
	s.stopHub()
	for _, st := range []*stream{pub, tick} {
		if e := joinerOf(t, st.expect(live.TypeEnd)); e.End.Reason != live.ReasonServerShutdown {
			t.Fatalf("end = %+v", e)
		}
		st.expectClosed()
	}
}

func TestTicketStreamNeverLogsTheToken(t *testing.T) {
	s := newStreamEnv(t, nil)
	row := s.queue(0)
	j := s.joined(row.Slug, "Ana")
	st := s.open("/tickets/" + j.Token + "/stream")
	st.expect(live.TypeSnapshot)
	s.leave(j.Token)
	st.expect(live.TypeView)
	st.expect(live.TypeEnd)
	st.expectClosed()
	s.get("/tickets/" + strings.Repeat("B", tokenLen) + "/stream")
	time.Sleep(100 * time.Millisecond)

	found := false
	for _, entry := range s.logs.All() {
		line := entry.Message + fmt.Sprint(entry.ContextMap())
		if strings.Contains(line, j.Token) || strings.Contains(line, strings.Repeat("B", tokenLen)) {
			t.Fatalf("token in log line: %s", line)
		}
		if entry.ContextMap()["path"] == "/api/v1/tickets/{ticketToken}/stream" {
			found = true
		}
	}
	if !found {
		t.Fatal("no request log line for the ticket stream")
	}
}
