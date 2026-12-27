package httpx

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func TestRateLimitRefuses(t *testing.T) {
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	limiter := ratelimiter.New(rules, nil, zap.NewNop().Sugar())
	served := 0
	h := RateLimit(limiter, nil, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests || served != 1 {
		t.Fatalf("status = %d, served = %d, want 429 after one served request", rec.Code, served)
	}
	if got := rec.Header().Get("Retry-After"); got != "60" {
		t.Fatalf("Retry-After = %q, want 60", got)
	}
	if p := decodeProblem(t, rec); p.Code != "rate_limited" || p.Status != http.StatusTooManyRequests {
		t.Fatalf("problem = %+v, want rate_limited 429", p)
	}
}

func TestRetryAfterIsAtLeastOneSecond(t *testing.T) {
	for _, wait := range []time.Duration{0, 10 * time.Millisecond} {
		rec := httptest.NewRecorder()
		WriteRateLimited(rec, httptest.NewRequest(http.MethodGet, "/", nil), ratelimiter.Decision{RetryAfter: wait})
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Errorf("wait %v: Retry-After = %q, want 1", wait, got)
		}
	}
}

func testUser(r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.Header.Get("X-Test-User"))
	return id, err == nil
}

func statusFor(h http.Handler, user string) int {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Test-User", user)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func TestSignedInRequestsUseTheUserBucket(t *testing.T) {
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}:   {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
		{Name: ratelimiter.Requests, Scope: ratelimiter.User}: {Limit: 1, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	limiter := ratelimiter.New(rules, nil, zap.NewNop().Sugar())
	h := RateLimit(limiter, testUser, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	first, second := uuid.NewString(), uuid.NewString()
	for _, who := range []string{first, second, ""} {
		if got := statusFor(h, who); got != http.StatusOK {
			t.Fatalf("first request of %q = %d, want 200", who, got)
		}
	}
	for _, who := range []string{first, second, ""} {
		if got := statusFor(h, who); got != http.StatusTooManyRequests {
			t.Errorf("second request of %q = %d, want 429", who, got)
		}
	}
}

func TestProtectedRoutesCountByUserWhenSignedIn(t *testing.T) {
	limiter := ratelimiter.New(ratelimiter.Settings{}, nil, zap.NewNop().Sugar())
	h := RateLimit(limiter, testUser, func(*http.Request) bool { return true })(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	drain := func(who string) {
		t.Helper()
		for range 2 * ratelimiter.ProtectedRule.Limit {
			if statusFor(h, who) == http.StatusTooManyRequests {
				return
			}
		}
		t.Fatalf("%q was never refused", who)
	}

	drain(uuid.NewString())
	for _, who := range []string{uuid.NewString(), ""} {
		if got := statusFor(h, who); got != http.StatusOK {
			t.Errorf("%q beside a drained user = %d, want 200", who, got)
		}
	}
	drain("")
	if got := statusFor(h, uuid.NewString()); got != http.StatusOK {
		t.Errorf("a user beside a drained IP = %d, want 200", got)
	}
}

func TestClientKey(t *testing.T) {
	for addr, want := range map[string]string{
		"203.0.113.7":          "203.0.113.7",
		"::ffff:203.0.113.7":   "203.0.113.7",
		"2001:db8:1:2:aaaa::1": "2001:db8:1:2::/64",
		"2001:db8:1:2:bbbb::9": "2001:db8:1:2::/64",
		"2001:db8:1:3::1":      "2001:db8:1:3::/64",
		"fe80::1%eth0":         "fe80::/64",
		"not-an-ip":            "not-an-ip",
	} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = net.JoinHostPort(addr, "1234")
		if got := ClientKey(req); got != want {
			t.Errorf("ClientKey(%q) = %q, want %q", addr, got, want)
		}
	}
}

func TestSetRateLimitHeaders(t *testing.T) {
	h := http.Header{}
	SetRateLimitHeaders(h, nil)
	if len(h) != 0 {
		t.Fatalf("headers without a policy = %v", h)
	}
	SetRateLimitHeaders(h, &ratelimiter.PolicyState{
		ID:        ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.User},
		Limit:     30,
		Window:    time.Hour,
		Remaining: 7,
		Reset:     2*time.Second + time.Millisecond,
	})
	if got, want := h.Get("RateLimit-Policy"), `"join_total_user";q=30;w=3600`; got != want {
		t.Errorf("RateLimit-Policy = %s, want %s", got, want)
	}
	if got, want := h.Get("RateLimit"), `"join_total_user";r=7;t=3`; got != want {
		t.Errorf("RateLimit = %s, want %s", got, want)
	}
}

func TestRateLimitDoesNothingWithoutALimiter(t *testing.T) {
	served := 0
	user := func(*http.Request) (uuid.UUID, bool) {
		t.Error("the access token was checked with rate limiting off")
		return uuid.Nil, false
	}
	h := RateLimit(nil, user, nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))
	if got := statusFor(h, ""); got != http.StatusOK || served != 1 {
		t.Fatalf("status = %d, served = %d", got, served)
	}
}

func newStreamServer(t *testing.T, settings ratelimiter.Settings) *httptest.Server {
	t.Helper()
	limiter := ratelimiter.New(settings, nil, zap.NewNop().Sugar())
	srv := httptest.NewServer(LimitStreams(limiter, testUser)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	})))
	t.Cleanup(srv.Close)
	return srv
}

func openStream(t *testing.T, srv *httptest.Server, user string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test-User", user)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("open a stream: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func wantStream(t *testing.T, srv *httptest.Server, user string, want int) *http.Response {
	t.Helper()
	resp := openStream(t, srv, user)
	if resp.StatusCode != want {
		t.Fatalf("stream of %q = %d, want %d", user, resp.StatusCode, want)
	}
	return resp
}

func TestLimitStreams(t *testing.T) {
	srv := newStreamServer(t, ratelimiter.Settings{
		{Name: ratelimiter.Streams, Scope: ratelimiter.IP}: {Limit: 1, Mode: ratelimiter.Enforce},
	})
	first := wantStream(t, srv, "", http.StatusOK)

	refused := wantStream(t, srv, "", http.StatusTooManyRequests)
	if got := refused.Header.Get("Retry-After"); got != "30" {
		t.Errorf("Retry-After = %q, want 30", got)
	}
	for _, name := range []string{"RateLimit", "RateLimit-Policy"} {
		if got := refused.Header.Get(name); got != "" {
			t.Errorf("%s = %q, want none", name, got)
		}
	}
	var p Problem
	if err := json.NewDecoder(refused.Body).Decode(&p); err != nil || p.Code != "rate_limited" {
		t.Errorf("problem = %+v, %v, want rate_limited", p, err)
	}

	first.Body.Close()
	for deadline := time.Now().Add(2 * time.Second); openStream(t, srv, "").StatusCode != http.StatusOK; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("closing a stream made no room for another")
		}
	}
}

func TestLimitStreamsCountsAUserOrAnIP(t *testing.T) {
	srv := newStreamServer(t, ratelimiter.Settings{
		{Name: ratelimiter.Streams, Scope: ratelimiter.IP}:   {Limit: 1, Mode: ratelimiter.Enforce},
		{Name: ratelimiter.Streams, Scope: ratelimiter.User}: {Limit: 1, Mode: ratelimiter.Enforce},
	})
	for _, who := range []string{uuid.NewString(), uuid.NewString(), ""} {
		wantStream(t, srv, who, http.StatusOK)
		wantStream(t, srv, who, http.StatusTooManyRequests)
	}
}

func TestLimitStreamsReportOnly(t *testing.T) {
	const series = `rate_limit_refusals_total{limit="streams",outcome="would_block",scope="ip"} `
	wouldBlock := func() float64 {
		t.Helper()
		rec := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for line := range strings.Lines(rec.Body.String()) {
			if value, ok := strings.CutPrefix(line, series); ok {
				n, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
				if err != nil {
					t.Fatalf("parse %q: %v", line, err)
				}
				return n
			}
		}
		t.Fatalf("metrics lack %s", series)
		return 0
	}
	srv := newStreamServer(t, ratelimiter.Settings{
		{Name: ratelimiter.Streams, Scope: ratelimiter.IP}: {Limit: 1, Mode: ratelimiter.Report},
	})
	before := wouldBlock()

	wantStream(t, srv, "", http.StatusOK)
	if rose := wouldBlock() - before; rose != 0 {
		t.Fatalf("would_block rose by %v after one stream, want 0", rose)
	}
	wantStream(t, srv, "", http.StatusOK)
	if rose := wouldBlock() - before; rose != 1 {
		t.Fatalf("would_block rose by %v after a second stream, want 1", rose)
	}
}

func TestLimitStreamsDoesNothingWithoutALimiter(t *testing.T) {
	served := 0
	user := func(*http.Request) (uuid.UUID, bool) {
		t.Error("the access token was checked with rate limiting off")
		return uuid.Nil, false
	}
	h := LimitStreams(nil, user)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ }))
	if got := statusFor(h, ""); got != http.StatusOK || served != 1 {
		t.Fatalf("status = %d, served = %d", got, served)
	}
}
