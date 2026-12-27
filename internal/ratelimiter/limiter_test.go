package ratelimiter

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/metrics"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

var errStoreDown = errors.New("store is down")

type fakeStore struct {
	Store
	mu    sync.Mutex
	calls int
	take  func(ctx context.Context, takes []Take) ([]Result, error)
}

func newFakeStore() *fakeStore {
	memory := NewMemoryStore()
	return &fakeStore{Store: memory, take: memory.Take}
}

func (s *fakeStore) Take(ctx context.Context, takes []Take) ([]Result, error) {
	s.mu.Lock()
	s.calls++
	take := s.take
	s.mu.Unlock()
	return take(ctx, takes)
}

func (s *fakeStore) use(take func(ctx context.Context, takes []Take) ([]Result, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.take = take
}

func (s *fakeStore) called() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func fail(context.Context, []Take) ([]Result, error) {
	return nil, errStoreDown
}

func newTestLimiter(source Source, primary Store) *Limiter {
	return New(source, primary, zap.NewNop().Sugar())
}

func requestsRule(limit int) Settings {
	return Settings{{Requests, IP}: {Limit: limit, Window: time.Minute, Mode: Enforce}}
}

func allow(t *testing.T, l *Limiter) Decision {
	t.Helper()
	return l.Allow(t.Context(), Check{ID: ID{Requests, IP}, Key: "a"})
}

func wantDecision(t *testing.T, got Decision, allowed bool) {
	t.Helper()
	if got.Allowed != allowed {
		t.Fatalf("decision = %+v, want Allowed %v", got, allowed)
	}
}

func wantStoreName(t *testing.T, l *Limiter, want string) {
	t.Helper()
	if got := l.StoreName(); got != want {
		t.Fatalf("StoreName() = %q, want %q", got, want)
	}
}

func metric(t *testing.T, series string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for line := range strings.Lines(rec.Body.String()) {
		if value, ok := strings.CutPrefix(line, series+" "); ok {
			v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			if err != nil {
				t.Fatalf("bad metrics line %q: %v", line, err)
			}
			return v
		}
	}
	return 0
}

func refusals(t *testing.T, id ID, outcome string) float64 {
	t.Helper()
	return metric(t, `rate_limit_refusals_total{limit="`+string(id.Name)+`",outcome="`+outcome+`",scope="`+string(id.Scope)+`"}`)
}

func TestNilLimiterAllows(t *testing.T) {
	t.Parallel()
	var l *Limiter

	got := allow(t, l)
	if !got.Allowed || got.Policy != nil || got.RetryAfter != 0 {
		t.Fatalf("decision = %+v, want allowed without a policy", got)
	}
	wantStoreName(t, l, "memory")
}

func TestModes(t *testing.T) {
	id := ID{Requests, IP}
	tests := map[Mode]struct {
		secondAllowed       bool
		policy              bool
		calls               int
		blocked, wouldBlock float64
	}{
		Enforce: {policy: true, calls: 2, blocked: 1},
		Report:  {secondAllowed: true, calls: 2, wouldBlock: 1},
		Off:     {secondAllowed: true},
	}

	for mode, want := range tests {
		t.Run(string(mode), func(t *testing.T) {
			store := newFakeStore()
			l := newTestLimiter(Settings{id: {Limit: 1, Window: time.Minute, Mode: mode}}, store)
			blocked, wouldBlock := refusals(t, id, "blocked"), refusals(t, id, "would_block")

			wantDecision(t, allow(t, l), true)
			second := allow(t, l)

			wantDecision(t, second, want.secondAllowed)
			if (second.Policy != nil) != want.policy {
				t.Errorf("Policy = %+v, want one: %v", second.Policy, want.policy)
			}
			if got := store.called(); got != want.calls {
				t.Errorf("store called %d times, want %d", got, want.calls)
			}
			if got := refusals(t, id, "blocked") - blocked; got != want.blocked {
				t.Errorf("blocked rose by %v, want %v", got, want.blocked)
			}
			if got := refusals(t, id, "would_block") - wouldBlock; got != want.wouldBlock {
				t.Errorf("would_block rose by %v, want %v", got, want.wouldBlock)
			}
		})
	}
}

func TestUnknownIDIsNotChecked(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	l := newTestLimiter(Settings{}, store)

	got := allow(t, l)
	if !got.Allowed || got.Policy != nil || store.called() != 0 {
		t.Fatalf("decision = %+v after %d store calls, want allowed without a policy or a call", got, store.called())
	}
}

func TestStoreKeyHoldsTheNameScopeAndLimit(t *testing.T) {
	t.Parallel()
	var keys []string
	store := newFakeStore()
	store.use(func(_ context.Context, takes []Take) ([]Result, error) {
		for _, take := range takes {
			keys = append(keys, take.Key)
		}
		return make([]Result, len(takes)), nil
	})

	newTestLimiter(Defaults(), store).Allow(t.Context(), Check{ID: ID{JoinQueue, User}, Key: "7:u1"})

	if len(keys) != 1 || keys[0] != "join_queue:user:5:7:u1" {
		t.Fatalf("store keys = %q, want join_queue:user:5:7:u1", keys)
	}
}

func TestDecisionReportsTheTightestPolicy(t *testing.T) {
	t.Parallel()
	loose, tight, reported := ID{Requests, IP}, ID{JoinQueue, IP}, ID{JoinTotal, IP}
	l := newTestLimiter(Settings{
		loose:    {Limit: 5, Window: time.Minute, Mode: Enforce},
		tight:    {Limit: 2, Window: time.Hour, Mode: Enforce},
		reported: {Limit: 1, Window: time.Minute, Mode: Report},
	}, nil)

	got := l.Allow(t.Context(), Check{loose, "a", nil}, Check{tight, "a", nil}, Check{reported, "a", nil})

	if !got.Allowed || got.RetryAfter != 0 || got.Policy == nil {
		t.Fatalf("decision = %+v, want allowed with a policy", got)
	}
	p := *got.Policy
	if p.ID != tight || p.Limit != 2 || p.Window != time.Hour || p.Remaining != 1 {
		t.Fatalf("policy = %+v, want %v with 1 of 2 remaining in an hour", p, tight)
	}
	if p.Reset <= 0 || p.Reset > 30*time.Minute {
		t.Fatalf("Reset = %v, want in (0, 30m]", p.Reset)
	}
}

func TestRefusalReportsTheLongestWait(t *testing.T) {
	short, long, open, reported := ID{Requests, IP}, ID{JoinTotal, IP}, ID{JoinQueue, IP}, ID{JoinQueue, User}
	l := newTestLimiter(Settings{
		short:    {Limit: 1, Window: time.Minute, Mode: Enforce},
		long:     {Limit: 1, Window: time.Hour, Mode: Enforce},
		open:     {Limit: 5, Window: time.Minute, Mode: Enforce},
		reported: {Limit: 1, Window: 24 * time.Hour, Mode: Report},
	}, nil)
	checks := []Check{{short, "a", nil}, {long, "a", nil}, {open, "a", nil}, {reported, "a", nil}}
	wantDecision(t, l.Allow(t.Context(), checks...), true)
	wouldBlock := refusals(t, reported, "would_block")
	blocked := map[ID]float64{}
	for _, id := range []ID{short, long, open, reported} {
		blocked[id] = refusals(t, id, "blocked")
	}

	got := l.Allow(t.Context(), checks...)

	wantDecision(t, got, false)
	if got.Policy == nil || got.Policy.ID != long || got.Policy.Remaining != 0 {
		t.Fatalf("policy = %+v, want %v with none remaining", got.Policy, long)
	}
	if got.RetryAfter <= time.Minute || got.RetryAfter > time.Hour {
		t.Fatalf("RetryAfter = %v, want in (1m, 1h]", got.RetryAfter)
	}
	if rose := refusals(t, reported, "would_block") - wouldBlock; rose != 1 {
		t.Errorf("would_block rose by %v, want 1", rose)
	}
	for id, want := range map[ID]float64{short: 1, long: 1, open: 0, reported: 0} {
		if rose := refusals(t, id, "blocked") - blocked[id]; rose != want {
			t.Errorf("blocked for %v rose by %v, want %v", id, rose, want)
		}
	}
}

func TestFallsBackToMemoryAndReturns(t *testing.T) {
	const (
		errorsTotal = "rate_limit_redis_errors_total"
		active      = "rate_limit_fallback_active"
	)
	now := time.Unix(1_000, 0)
	store := newFakeStore()
	l := newTestLimiter(requestsRule(1), store)
	l.now = func() time.Time { return now }
	failures := metric(t, errorsTotal)
	wantStoreName(t, l, "redis")

	store.use(fail)
	wantDecision(t, allow(t, l), true)
	wantStoreName(t, l, "memory")
	wantDecision(t, allow(t, l), false)

	now = now.Add(5*time.Second - time.Millisecond)
	wantDecision(t, allow(t, l), false)
	if got := store.called(); got != 1 {
		t.Fatalf("primary called %d times within 5s of failing, want 1", got)
	}

	now = now.Add(time.Millisecond)
	wantDecision(t, allow(t, l), false)
	wantStoreName(t, l, "memory")
	wantDecision(t, allow(t, l), false)
	if got := store.called(); got != 2 {
		t.Fatalf("primary called %d times after 5s, want 2", got)
	}
	if got := metric(t, errorsTotal) - failures; got != 2 {
		t.Errorf("%s rose by %v, want 2", errorsTotal, got)
	}
	if got := metric(t, active); got != 1 {
		t.Errorf("%s = %v on the fallback, want 1", active, got)
	}

	store.use(NewMemoryStore().Take)
	now = now.Add(5 * time.Second)
	wantDecision(t, allow(t, l), true)
	wantStoreName(t, l, "redis")
	wantDecision(t, allow(t, l), false)
	if got := store.called(); got != 4 {
		t.Fatalf("primary called %d times once it recovered, want 4", got)
	}
	if got := metric(t, active); got != 0 {
		t.Errorf("%s = %v after the fallback, want 0", active, got)
	}
}

func TestFallbackIsLoggedOnce(t *testing.T) {
	t.Parallel()
	const requests = 20
	core, logs := observer.New(zap.DebugLevel)
	now := time.Unix(1_000, 0)
	store := newFakeStore()
	l := New(requestsRule(requests), store, zap.New(core).Sugar())
	l.now = func() time.Time { return now }
	l.timeout = 10 * time.Second
	allowTogether := func() {
		var wg sync.WaitGroup
		for range requests {
			wg.Go(func() { allow(t, l) })
		}
		wg.Wait()
	}

	var arrived sync.WaitGroup
	arrived.Add(requests)
	store.use(func(context.Context, []Take) ([]Result, error) {
		arrived.Done()
		arrived.Wait()
		return nil, errStoreDown
	})
	allowTogether()
	if got := logs.Len(); got != 1 {
		t.Fatalf("%d log entries after %d requests failed together, want 1", got, requests)
	}

	store.use(fail)
	now = now.Add(5 * time.Second)
	allowTogether()
	if got := logs.Len(); got != 1 {
		t.Fatalf("%d log entries after another failure, want 1", got)
	}

	store.use(NewMemoryStore().Take)
	now = now.Add(5 * time.Second)
	allowTogether()
	if got := logs.Len(); got != 2 {
		t.Fatalf("%d log entries after the fallback ended, want 2", got)
	}
}

func TestLateSuccessDoesNotEndTheFallback(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	store := newFakeStore()
	l := newTestLimiter(requestsRule(5), store)
	l.timeout = 10 * time.Second
	store.use(func(ctx context.Context, takes []Take) ([]Result, error) {
		close(started)
		<-release
		return NewMemoryStore().Take(ctx, takes)
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		allow(t, l)
	}()
	<-started

	store.use(fail)
	allow(t, l)
	close(release)
	<-done

	wantStoreName(t, l, "memory")
}

func TestOneRequestAtATimeRetriesThePrimary(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000, 0)
	store := newFakeStore()
	l := newTestLimiter(requestsRule(5), store)
	l.now = func() time.Time { return now }
	store.use(fail)
	allow(t, l)

	now = now.Add(5 * time.Second)
	store.use(func(ctx context.Context, takes []Take) ([]Result, error) {
		store.use(fail)
		allow(t, l)
		return NewMemoryStore().Take(ctx, takes)
	})
	allow(t, l)

	if got := store.called(); got != 2 {
		t.Fatalf("primary called %d times, want 2", got)
	}
	wantStoreName(t, l, "redis")
}

func TestSlowStoreIsGivenUpOn(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.use(func(ctx context.Context, _ []Take) ([]Result, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	l := newTestLimiter(requestsRule(1), store)

	wantFallbackWithin200ms(t, l)
}

func TestSilentRedisIsGivenUpOn(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()
	l := newTestLimiter(requestsRule(1), newRedisStoreAt(t, "redis://"+listener.Addr().String(), KeyPrefix))

	wantFallbackWithin200ms(t, l)
}

func wantFallbackWithin200ms(t *testing.T, l *Limiter) {
	t.Helper()
	start := time.Now()
	got := allow(t, l)
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Fatalf("Allow() took %v, want at most 200ms", took)
	}
	wantDecision(t, got, true)
	wantStoreName(t, l, "memory")
	wantDecision(t, allow(t, l), false)
}

func newRedisStoreAt(t *testing.T, url, prefix string) *RedisStore {
	t.Helper()
	client, err := cache.NewRedisClient(url)
	if err != nil {
		t.Fatalf("NewRedisClient() error = %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return NewRedisStore(client.Redis(), prefix)
}

func TestClientDisconnectIsNotAFailure(t *testing.T) {
	t.Parallel()
	var ctxErr error
	store := newFakeStore()
	store.use(func(ctx context.Context, takes []Take) ([]Result, error) {
		if ctxErr = ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return NewMemoryStore().Take(ctx, takes)
	})
	l := newTestLimiter(requestsRule(1), store)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	wantDecision(t, l.Allow(ctx, Check{ID: ID{Requests, IP}, Key: "a"}), true)

	if ctxErr != nil || store.called() != 1 {
		t.Fatalf("primary called %d times with context error %v, want once with a live context", store.called(), ctxErr)
	}
	wantStoreName(t, l, "redis")
}

func TestTwoInstancesShareACount(t *testing.T) {
	t.Parallel()
	store := newTestRedisStore(t)
	first := newTestLimiter(requestsRule(3), store)
	second := newTestLimiter(requestsRule(3), newRedisStoreAt(t, os.Getenv(envRedisURL), store.prefix))
	first.timeout, second.timeout = 2*time.Second, 2*time.Second

	for i, l := range []*Limiter{first, second, first, second} {
		wantDecision(t, allow(t, l), i < 3)
		wantStoreName(t, l, "redis")
	}
}

func TestUnreachableRedisStillLimits(t *testing.T) {
	t.Parallel()
	l := newTestLimiter(requestsRule(1), newRedisStoreAt(t, "redis://127.0.0.1:1", KeyPrefix))

	wantDecision(t, allow(t, l), true)
	wantDecision(t, allow(t, l), false)
	wantStoreName(t, l, "memory")
}

func TestMemoryOnlyLimits(t *testing.T) {
	t.Parallel()
	l := newTestLimiter(requestsRule(1), nil)

	wantStoreName(t, l, "memory")
	wantDecision(t, allow(t, l), true)
	wantDecision(t, allow(t, l), false)
}

func TestMemoryFailureAllows(t *testing.T) {
	t.Parallel()
	core, logs := observer.New(zap.DebugLevel)
	l := New(requestsRule(1), nil, zap.New(core).Sugar())
	l.memory = &fakeStore{take: fail}

	got := allow(t, l)

	if !got.Allowed || got.Policy != nil || logs.Len() != 1 {
		t.Fatalf("decision = %+v with %d log entries, want allowed without a policy and logged once", got, logs.Len())
	}
}

func TestFixedRuleReplacesTheSettings(t *testing.T) {
	for name, settings := range map[string]Settings{
		"not in the settings": {},
		"off in the settings": {{RequestsProtected, IP}: {Limit: 1, Window: time.Minute, Mode: Off}},
		"higher in settings":  {{RequestsProtected, IP}: {Limit: 100, Window: time.Minute, Mode: Enforce}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newTestLimiter(settings, nil)
			check := Check{ID: ID{RequestsProtected, IP}, Key: "a", Fixed: &Rule{Limit: 1, Window: time.Minute, Mode: Enforce}}
			wantDecision(t, l.Allow(t.Context(), check), true)
			wantDecision(t, l.Allow(t.Context(), check), false)
		})
	}
}

func TestProtectedRequestsAreNotASetting(t *testing.T) {
	for _, scope := range []Scope{IP, User} {
		if _, ok := Defaults()[ID{RequestsProtected, scope}]; ok {
			t.Fatalf("requests_protected per %s can be changed", scope)
		}
	}
	want := Rule{Limit: 300, Window: time.Minute, Mode: Enforce}
	if ProtectedRule != want {
		t.Fatalf("ProtectedRule = %+v, want %+v", ProtectedRule, want)
	}
}

func TestChangingTheLimitStartsTheCountAgain(t *testing.T) {
	id := ID{JoinTotal, IP}
	rule := func(limit int, mode Mode) Rule { return Rule{Limit: limit, Window: time.Hour, Mode: mode} }
	forEachStore(t, func(t *testing.T, s Store) {
		settings := Settings{id: rule(3, Enforce)}
		l := newTestLimiter(settings, s)
		l.timeout = 2 * time.Second
		take := func(client string, allowed bool, remaining int) {
			t.Helper()
			got := l.Allow(t.Context(), Check{ID: id, Key: client})
			wantDecision(t, got, allowed)
			if got.Policy == nil || got.Policy.Remaining != remaining {
				t.Fatalf("policy = %+v, want %d remaining", got.Policy, remaining)
			}
		}

		for remaining := 2; remaining >= 0; remaining-- {
			take("raised", true, remaining)
		}
		take("raised", false, 0)
		settings[id] = rule(10, Enforce)
		take("raised", true, 9)

		take("lowered", true, 9)
		settings[id] = rule(2, Enforce)
		take("lowered", true, 1)
		take("lowered", true, 0)
		take("lowered", false, 0)

		take("kept", true, 1)
		settings[id] = rule(2, Enforce)
		take("kept", true, 0)
		take("kept", false, 0)

		settings[id] = rule(2, Report)
		for range 2 {
			wantDecision(t, l.Allow(t.Context(), Check{ID: id, Key: "reported"}), true)
		}
		settings[id] = rule(2, Enforce)
		take("reported", false, 0)
		wantStoreName(t, l, "redis")
	})
}

func TestRequestDefaults(t *testing.T) {
	want := Rule{Limit: 300, Window: time.Minute, Mode: Enforce}
	for _, scope := range []Scope{IP, User} {
		if got := Defaults()[ID{Requests, scope}]; got != want {
			t.Errorf("requests per %s = %+v, want %+v", scope, got, want)
		}
	}
}

func TestJoinDefaults(t *testing.T) {
	for id, want := range map[ID]Rule{
		{JoinQueue, IP}:   {Limit: 20, Window: time.Minute, Mode: Enforce},
		{JoinQueue, User}: {Limit: 5, Window: time.Minute, Mode: Enforce},
		{JoinTotal, IP}:   {Limit: 200, Window: time.Hour, Mode: Enforce},
		{JoinTotal, User}: {Limit: 30, Window: time.Hour, Mode: Enforce},
	} {
		if got := Defaults()[id]; got != want {
			t.Errorf("%s per %s = %+v, want %+v", id.Name, id.Scope, got, want)
		}
	}
}

func TestSignUpDefaults(t *testing.T) {
	want := Rule{Limit: 5, Window: time.Hour, Mode: Report}
	if got := Defaults()[ID{SignUp, IP}]; got != want {
		t.Errorf("sign-ups per ip = %+v, want %+v", got, want)
	}
}

func TestStreamDefaults(t *testing.T) {
	for scope, want := range map[Scope]Rule{
		IP:   {Limit: 300, Mode: Report},
		User: {Limit: 20, Mode: Report},
	} {
		if got := Defaults()[ID{Streams, scope}]; got != want {
			t.Errorf("streams per %s = %+v, want %+v", scope, got, want)
		}
	}
}
