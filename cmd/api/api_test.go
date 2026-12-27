package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/admin"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/meta"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestRequestTimeoutBelowWriteTimeout(t *testing.T) {
	if requestTimeout >= writeTimeout {
		t.Fatalf("requestTimeout %v must be below writeTimeout %v", requestTimeout, writeTimeout)
	}
}

func limitRequests(t *testing.T, limit int) *ratelimiter.Limiter {
	t.Helper()
	rules := ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}: {Limit: limit, Window: time.Minute, Mode: ratelimiter.Enforce},
	}
	return ratelimiter.New(rules, nil, zap.NewNop().Sugar())
}

func TestRateLimitedResponseKeepsCORSHeaders(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	var rec *httptest.ResponseRecorder
	for range 2 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/docs/doc.json", nil)
		req.Header.Set("Origin", "http://example.com")
		rec = httptest.NewRecorder()
		app.mux.ServeHTTP(rec, req)
	}

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://example.com" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want http://example.com", got)
	}
	exposed := strings.Split(strings.ToLower(rec.Header().Get("Access-Control-Expose-Headers")), ", ")
	for _, name := range []string{"retry-after", "ratelimit", "ratelimit-policy"} {
		if !slices.Contains(exposed, name) {
			t.Errorf("Access-Control-Expose-Headers = %q, want %s in it", exposed, name)
		}
	}
}

func TestIPv6ClientsAreLimitedPerSubnetAndLoggedInFull(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	app := newApplication(&config.Config{}, zap.New(core).Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	requests := []struct {
		ip     string
		status int
	}{
		{"2001:db8:1:2:aaaa::1", http.StatusOK},
		{"2001:db8:1:2:bbbb::9", http.StatusTooManyRequests},
		{"2001:db8:1:3::1", http.StatusOK},
	}
	for _, request := range requests {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/docs/doc.json", nil)
		req.RemoteAddr = net.JoinHostPort(request.ip, "1234")
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, req)
		if rec.Code != request.status {
			t.Errorf("%s = %d, want %d", request.ip, rec.Code, request.status)
		}
	}

	var logged []string
	for _, entry := range logs.FilterMessage("request").All() {
		logged = append(logged, fmt.Sprint(entry.ContextMap()["remote_ip"]))
	}
	want := []string{requests[0].ip, requests[1].ip, requests[2].ip}
	if !slices.Equal(logged, want) {
		t.Errorf("logged remote_ip = %q, want %q", logged, want)
	}
}

func TestServeCancelsRequestContextsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	app := &application{
		cfg:    &config.Config{App: config.AppConfig{ShutdownTimeout: 5 * time.Second}},
		logger: zap.NewNop().Sugar(),
		mux: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			<-r.Context().Done()
		}),
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	served := make(chan error, 1)
	go func() { served <- app.serve(ctx, ln) }()

	go func() {
		if resp, err := http.Get("http://" + ln.Addr().String()); err == nil {
			_ = resp.Body.Close()
		}
	}()

	<-started
	cancel()

	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve() did not return after the context was cancelled")
	}
}

func TestHealthIsNotRateLimited(t *testing.T) {
	cfg := &config.Config{}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	for i := range 3 {
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}
}

func TestEveryResponseIsNoStore(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, limitRequests(t, 2))
	app.mount()

	for _, path := range []string{"/api/v1/health", "/api/v1/docs", "/api/v1/docs/doc.json", "/api/v1/nope"} {
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("GET %s (%d) Cache-Control = %q, want no-store", path, rec.Code, got)
		}
		if path == "/api/v1/nope" && rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d", path, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/docs/doc.json", nil))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("rate-limited response = %d, Cache-Control %q", rec.Code, rec.Header().Get("Cache-Control"))
	}
}

func TestMetaMayBeCachedButItsErrorsMayNot(t *testing.T) {
	cfg := &config.Config{App: config.AppConfig{CORSAllowedOrigins: []string{"http://example.com"}}}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, nil, meta.NewHandler("1.2.3", "", fakeLimits{}, zap.NewNop().Sugar()), nil, nil, nil, nil, nil, limitRequests(t, 1))
	app.mount()

	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/meta", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "public, max-age=300" {
		t.Fatalf("GET /meta = %d, Cache-Control %q", rec.Code, rec.Header().Get("Cache-Control"))
	}

	rec = httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/meta", nil))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("rate-limited GET /meta = %d, Cache-Control %q, Retry-After %q", rec.Code, rec.Header().Get("Cache-Control"), rec.Header().Get("Retry-After"))
	}
}

type fakeLimits struct{}

func (fakeLimits) GetInstanceLimits(context.Context) (repo.GetInstanceLimitsRow, error) {
	return repo.GetInstanceLimitsRow{QueuesPerHost: 10, ActiveTicketsPerQueue: 500}, nil
}

type fakeStreams struct {
	deadline chan bool
}

func (f fakeStreams) Routes(r chi.Router) {
	r.Get("/public/queues/{slug}/stream", func(w http.ResponseWriter, r *http.Request) {
		_, ok := r.Context().Deadline()
		f.deadline <- ok
	})
}

func TestStreamsSitOutsideTheRequestTimeoutButBehindTheRateLimiter(t *testing.T) {
	cfg := &config.Config{}
	pass := func(next http.Handler) http.Handler { return next }
	tickets := ticket.NewHandler(nil, zap.NewNop().Sugar(), nil).WithAuth(pass, pass)
	streams := fakeStreams{deadline: make(chan bool, 1)}
	app := newApplication(cfg, zap.NewNop().Sugar(), nil, &cache.NoOpCacheClient{}, nil, nil, nil, tickets, nil, nil, nil, nil, nil, streams, limitRequests(t, 1))
	app.mount()

	mux := app.mux.(*chi.Mux)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/public/queues/abc/stream"},
		{http.MethodGet, "/api/v1/public/queues/abc"},
		{http.MethodPost, "/api/v1/public/queues/abc/tickets"},
		{http.MethodGet, "/api/v1/tickets/abc"},
	} {
		if !mux.Match(chi.NewRouteContext(), route.method, route.path) {
			t.Fatalf("%s %s does not resolve", route.method, route.path)
		}
	}

	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/public/queues/abc/stream", nil))
	if hasDeadline := <-streams.deadline; hasDeadline {
		t.Fatal("the stream route runs under the request timeout")
	}
	rec = httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/public/queues/abc/stream", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second open status = %d, want 429", rec.Code)
	}
}

var protectedRequests = []string{
	"GET /me",
	"POST /auth/refresh",
	"GET /auth/google/start",
	"GET /auth/google/callback",
	"GET /auth/handoff",
	"GET /admin/rate-limits",
	"PATCH /admin/rate-limits",
	"GET /admin/users",
	"GET /admin/limits",
}

func limitedApp(t *testing.T, limiter *ratelimiter.Limiter) *application {
	t.Helper()
	logger := zap.NewNop().Sugar()
	origins, err := httpx.NewOrigins("http://example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	signIn := auth.NewHandler(nil, origins, logger)
	tickets := ticket.NewHandler(nil, logger, nil).WithAuth(signIn.OptionalUser, signIn.RequireUser)
	app := newApplication(&config.Config{}, logger, nil, &cache.NoOpCacheClient{}, nil, signIn, nil, tickets, meta.NewHandler("1.2.3", "", fakeLimits{}, logger), nil, nil, nil, nil, nil, limiter)
	app.admin = admin.NewHandler(nil, signIn.RequireUser, logger)
	app.mount()
	return app
}

func status(app *application, request string) int {
	method, path, _ := strings.Cut(request, " ")
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, httptest.NewRequest(method, apiBasePath+path, nil))
	return rec.Code
}

func wantNotRefused(t *testing.T, app *application, requests ...string) {
	t.Helper()
	for _, request := range requests {
		if got := status(app, request); got == http.StatusNotFound || got == http.StatusMethodNotAllowed || got == http.StatusTooManyRequests {
			t.Errorf("%s = %d", request, got)
		}
	}
}

func TestProtectedRoutesIgnoreTheRequestLimit(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1))

	wantNotRefused(t, app, protectedRequests...)
	wantNotRefused(t, app, "GET /meta")
	if got := status(app, "GET /meta"); got != http.StatusTooManyRequests {
		t.Fatalf("second GET /meta = %d, want 429", got)
	}
	wantNotRefused(t, app, protectedRequests...)
}

func TestProtectedRoutesHaveTheirOwnLimit(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1000))

	refused := 0
	for i := range 400 {
		if status(app, "GET /me") != http.StatusTooManyRequests {
			continue
		}
		if i < 300 {
			t.Fatalf("request %d was refused", i+1)
		}
		refused++
	}
	if refused == 0 {
		t.Fatal("none of 400 requests was refused")
	}
	wantNotRefused(t, app, "GET /meta")
}

func TestProtectedRoutesAreUnlimitedWithoutALimiter(t *testing.T) {
	app := limitedApp(t, nil)

	for range 400 {
		if got := status(app, "GET /me"); got == http.StatusTooManyRequests {
			t.Fatal("GET /me was refused")
		}
	}
}

func TestOtherMeRoutesAreNotProtected(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1))

	wantNotRefused(t, app, "GET /meta")
	for _, request := range []string{"GET /me/tickets", "PATCH /me", "POST /auth/logout", "POST /auth/logout-all"} {
		if got := status(app, request); got != http.StatusTooManyRequests {
			t.Errorf("%s = %d, want 429", request, got)
		}
	}
}

const (
	testKeyID    = "test-key"
	testIssuer   = "quezen-test"
	testAudience = "quezen-test-aud"
)

func testKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func signedToken(t *testing.T, key ed25519.PrivateKey, user uuid.UUID, expires time.Time) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
		"iss": testIssuer,
		"aud": testAudience,
		"sub": user.String(),
		"sid": "1",
		"jti": uuid.NewString(),
		"iat": expires.Add(-auth.AccessTokenTTL).Unix(),
		"exp": expires.Unix(),
	})
	token.Header["kid"] = testKeyID
	signed, err := token.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func signInApp(t *testing.T, key ed25519.PrivateKey, perIP, perUser int) *application {
	t.Helper()
	logger := zap.NewNop().Sugar()
	signer := auth.NewSigner(key, testKeyID, testIssuer, testAudience)
	service, err := auth.NewService(nil, nil, signer, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	origins, err := httpx.NewOrigins("http://example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	limiter := ratelimiter.New(ratelimiter.Settings{
		{Name: ratelimiter.Requests, Scope: ratelimiter.IP}:   {Limit: perIP, Window: time.Minute, Mode: ratelimiter.Enforce},
		{Name: ratelimiter.Requests, Scope: ratelimiter.User}: {Limit: perUser, Window: time.Minute, Mode: ratelimiter.Enforce},
	}, nil, logger)
	app := newApplication(&config.Config{}, logger, nil, &cache.NoOpCacheClient{}, nil, auth.NewHandler(service, origins, logger), nil, nil, meta.NewHandler("1.2.3", "", fakeLimits{}, logger), nil, nil, nil, nil, nil, limiter)
	app.mount()
	return app
}

func metaStatus(app *application, ip string, credential func(*http.Request)) int {
	req := httptest.NewRequest(http.MethodGet, apiBasePath+"/meta", nil)
	req.RemoteAddr = ip + ":1234"
	if credential != nil {
		credential(req)
	}
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, req)
	return rec.Code
}

func inHeader(token string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }
}

func inCookie(token string) func(*http.Request) {
	return func(r *http.Request) { r.AddCookie(&http.Cookie{Name: "__Host-qa_at", Value: token}) }
}

func wantMeta(t *testing.T, app *application, want int, ip string, credential func(*http.Request), what string) {
	t.Helper()
	if got := metaStatus(app, ip, credential); got != want {
		t.Fatalf("%s = %d, want %d", what, got, want)
	}
}

func TestForgedAndExpiredTokensCountAgainstTheIP(t *testing.T) {
	key, user := testKey(t), uuid.New()
	later := time.Now().Add(auth.AccessTokenTTL)
	for name, token := range map[string]string{
		"forged":  signedToken(t, testKey(t), user, later),
		"expired": signedToken(t, key, user, time.Now().Add(-time.Minute)),
	} {
		for way, credential := range map[string]func(string) func(*http.Request){"header": inHeader, "cookie": inCookie} {
			t.Run(name+" in the "+way, func(t *testing.T) {
				app := signInApp(t, key, 1, 1)
				valid := credential(signedToken(t, key, user, later))

				wantMeta(t, app, http.StatusOK, "192.0.2.1", credential(token), "the bad token")
				wantMeta(t, app, http.StatusTooManyRequests, "192.0.2.1", nil, "a guest on that IP")
				wantMeta(t, app, http.StatusOK, "192.0.2.2", valid, "the named user")
				wantMeta(t, app, http.StatusTooManyRequests, "192.0.2.3", valid, "the named user again")
			})
		}
	}
}

func TestASignedInUserHasOneBucketAndLeavesTheIPAlone(t *testing.T) {
	key, user := testKey(t), uuid.New()
	later := time.Now().Add(auth.AccessTokenTTL)
	app := signInApp(t, key, 1, 2)
	token := signedToken(t, key, user, later)

	wantMeta(t, app, http.StatusOK, "192.0.2.1", inHeader(token), "header from the first IP")
	wantMeta(t, app, http.StatusOK, "192.0.2.2", inCookie(token), "cookie from the second IP")
	wantMeta(t, app, http.StatusTooManyRequests, "192.0.2.1", inCookie(token), "cookie from the first IP")
	wantMeta(t, app, http.StatusTooManyRequests, "192.0.2.3", inHeader(token), "header from a third IP")
	wantMeta(t, app, http.StatusOK, "192.0.2.1", inHeader(signedToken(t, key, uuid.New(), later)), "another user on the first IP")
	wantMeta(t, app, http.StatusOK, "192.0.2.1", nil, "a guest on the first IP")
	wantMeta(t, app, http.StatusTooManyRequests, "192.0.2.1", nil, "the guest again")
}

func TestProtectedRoutesCountASignedInUserByAccount(t *testing.T) {
	key := testKey(t)
	later := time.Now().Add(auth.AccessTokenTTL)
	app := signInApp(t, key, 1000, 1000)
	refresh := func(credential func(*http.Request)) int {
		req := httptest.NewRequest(http.MethodPost, apiBasePath+"/auth/refresh", nil)
		req.RemoteAddr = "192.0.2.1:1234"
		if credential != nil {
			credential(req)
		}
		rec := httptest.NewRecorder()
		app.mux.ServeHTTP(rec, req)
		return rec.Code
	}
	spent := inHeader(signedToken(t, key, uuid.New(), later))

	refused := false
	for range 2 * ratelimiter.ProtectedRule.Limit {
		if refused = refresh(spent) == http.StatusTooManyRequests; refused {
			break
		}
	}
	if !refused {
		t.Fatal("the signed-in user was never refused")
	}
	for who, credential := range map[string]func(*http.Request){
		"another user on that IP": inHeader(signedToken(t, key, uuid.New(), later)),
		"a guest on that IP":      nil,
	} {
		if got := refresh(credential); got == http.StatusTooManyRequests || got == http.StatusNotFound || got == http.StatusInternalServerError {
			t.Errorf("%s = %d", who, got)
		}
	}
}

func TestTheAPIWideLimitSendsNoJoinHeaders(t *testing.T) {
	app := limitedApp(t, limitRequests(t, 1))
	wantNotRefused(t, app, "GET /meta")

	req := httptest.NewRequest(http.MethodPost, apiBasePath+"/public/queues/tq0000000001/tickets", nil)
	if !app.mux.(*chi.Mux).Match(chi.NewRouteContext(), req.Method, req.URL.Path) {
		t.Fatal("the join route does not resolve")
	}
	rec := httptest.NewRecorder()
	app.mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("join = %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	for _, name := range []string{"RateLimit", "RateLimit-Policy"} {
		if got := rec.Header().Get(name); got != "" {
			t.Errorf("%s = %s, want none", name, got)
		}
	}
}

type heldStreams struct {
	opened chan struct{}
}

func (s heldStreams) Routes(r chi.Router) {
	r.Get("/public/queues/{slug}/stream", func(_ http.ResponseWriter, r *http.Request) {
		select {
		case s.opened <- struct{}{}:
			<-r.Context().Done()
		case <-r.Context().Done():
		}
	})
}

func TestOpenStreamsAreCapped(t *testing.T) {
	key := testKey(t)
	streams := heldStreams{opened: make(chan struct{})}
	app := signInApp(t, key, 100, 100)
	app.streams = streams
	app.limiter = ratelimiter.New(ratelimiter.Settings{
		{Name: ratelimiter.Streams, Scope: ratelimiter.IP}:   {Limit: 1, Mode: ratelimiter.Enforce},
		{Name: ratelimiter.Streams, Scope: ratelimiter.User}: {Limit: 1, Mode: ratelimiter.Enforce},
	}, nil, zap.NewNop().Sugar())
	app.mount()

	var open sync.WaitGroup
	defer open.Wait()
	ctx, closeAll := context.WithCancel(t.Context())
	defer closeAll()
	stream := func(credential func(*http.Request)) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, apiBasePath+"/public/queues/abc/stream", nil)
		if credential != nil {
			credential(req)
		}
		rec, refused := httptest.NewRecorder(), make(chan struct{})
		open.Go(func() {
			defer close(refused)
			app.mux.ServeHTTP(rec, req)
		})
		select {
		case <-streams.opened:
			return nil
		case <-refused:
			return rec
		case <-time.After(10 * time.Second):
			t.Fatal("the stream neither opened nor was refused")
			return nil
		}
	}
	signedIn := inCookie(signedToken(t, key, uuid.New(), time.Now().Add(auth.AccessTokenTTL)))

	for who, credential := range map[string]func(*http.Request){"a guest": nil, "a user on that IP": signedIn} {
		if rec := stream(credential); rec != nil {
			t.Fatalf("first stream of %s = %d, want it open", who, rec.Code)
		}
		rec := stream(credential)
		if rec == nil {
			t.Fatalf("second stream of %s opened, want 429", who)
		}
		if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "30" {
			t.Errorf("second stream of %s = %d with Retry-After %q, want 429 with 30", who, rec.Code, rec.Header().Get("Retry-After"))
		}
		if got := metaStatus(app, "192.0.2.1", credential); got != http.StatusOK {
			t.Errorf("GET /meta of %s beside a stream = %d, want 200", who, got)
		}
	}
}

func TestSignUpsAreCountedPerClient(t *testing.T) {
	id := ratelimiter.ID{Name: ratelimiter.SignUp, Scope: ratelimiter.IP}
	limiter := ratelimiter.New(ratelimiter.Settings{id: {Limit: 1, Window: time.Hour, Mode: ratelimiter.Enforce}}, nil, zap.NewNop().Sugar())
	allow := signUpLimit(limiter)
	for i, want := range []struct {
		client  string
		allowed bool
	}{{"192.0.2.1", true}, {"192.0.2.1", false}, {"192.0.2.2", true}} {
		if got := allow(t.Context(), want.client); got != want.allowed {
			t.Errorf("sign-up %d from %s allowed = %v, want %v", i, want.client, got, want.allowed)
		}
	}
	if !signUpLimit(nil)(t.Context(), "192.0.2.1") {
		t.Error("a sign-up was refused with rate limiting off")
	}
}
