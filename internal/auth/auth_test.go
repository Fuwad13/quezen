package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const (
	testAppURL         = "https://app.test"
	testPreviewPattern = "https://web-*-team.preview.test"
	testPreviewHost    = "web-abc123-team.preview.test"
	testPreviewOrigin  = "https://" + testPreviewHost
	testKeyID          = "test-key"
	testIssuer         = "quezen-test"
	testAudience       = "quezen-test-aud"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type testEnv struct {
	t      *testing.T
	clock  *clock
	store  *fakeStore
	idp    *fakeIDP
	svc    *Service
	signer *Signer
	h      *Handler
	router http.Handler
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	c := &clock{t: time.Now()}
	store := newFakeStore(c.now)
	e := newTestEnvWithStore(t, c, store)
	e.store = store
	return e
}

func newTestEnvWithStore(t *testing.T, c *clock, store Store) *testEnv {
	t.Helper()
	idp := newFakeIDP(t)
	google, err := NewGoogleOIDC(t.Context(), GoogleOIDCConfig{
		Issuer:       idp.srv.URL,
		ClientID:     idp.clientID,
		ClientSecret: idp.secret,
		RedirectURL:  testAppURL + "/api/v1/auth/google/callback",
		HTTPClient:   idp.srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer := NewSigner(key, testKeyID, testIssuer, testAudience)
	svc, err := NewService(store, google, signer, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	svc.now = c.now
	origins, err := httpx.NewOrigins(testAppURL, []string{testPreviewPattern})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(svc, origins, zap.NewNop().Sugar())
	r := chi.NewRouter()
	r.Route("/api/v1", h.Routes)
	r.With(h.OptionalUser).HandleFunc("/optional", optionalProbe)
	return &testEnv{t: t, clock: c, idp: idp, svc: svc, signer: signer, h: h, router: r}
}

type req struct {
	method     string
	path       string
	cookies    []*http.Cookie
	header     map[string]string
	body       string
	remoteAddr string
}

func (e *testEnv) do(r req) *httptest.ResponseRecorder {
	e.t.Helper()
	var body io.Reader
	if r.body != "" {
		body = strings.NewReader(r.body)
	}
	hr := httptest.NewRequest(r.method, "https://api.test"+r.path, body)
	for _, c := range r.cookies {
		if c != nil {
			hr.AddCookie(&http.Cookie{Name: c.Name, Value: c.Value})
		}
	}
	for k, v := range r.header {
		hr.Header.Set(k, v)
	}
	if r.remoteAddr != "" {
		hr.RemoteAddr = r.remoteAddr
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, hr)
	return rec
}

func cookie(rec *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, c := range rec.Result().Cookies() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

func sameOriginHeader() map[string]string { return map[string]string{"Origin": testAppURL} }

type session struct {
	access  *http.Cookie
	refresh *http.Cookie
	rec     *httptest.ResponseRecorder
}

func (e *testEnv) startSignIn(returnTo string) (authURL string, signIn *http.Cookie) {
	e.t.Helper()
	path := "/api/v1/auth/google/start"
	if returnTo != "" {
		path += "?return_to=" + url.QueryEscape(returnTo)
	}
	rec := e.do(req{method: http.MethodGet, path: path})
	if rec.Code != http.StatusFound {
		e.t.Fatalf("start status = %d", rec.Code)
	}
	return rec.Header().Get("Location"), cookie(rec, signInCookie)
}

func (e *testEnv) callback(authURL string, signIn *http.Cookie, edit func(url.Values)) *httptest.ResponseRecorder {
	e.t.Helper()
	u, _ := url.Parse(authURL)
	q := url.Values{"state": {u.Query().Get("state")}, "code": {e.idp.authorize(authURL)}}
	if edit != nil {
		edit(q)
	}
	return e.do(req{method: http.MethodGet, path: "/api/v1/auth/google/callback?" + q.Encode(), cookies: []*http.Cookie{signIn}})
}

func (e *testEnv) signIn() session {
	e.t.Helper()
	authURL, signIn := e.startSignIn("")
	rec := e.callback(authURL, signIn, nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != testAppURL+"/" {
		e.t.Fatalf("callback = %d %s", rec.Code, rec.Header().Get("Location"))
	}
	s := session{access: cookie(rec, accessCookie), refresh: cookie(rec, refreshCookie), rec: rec}
	if s.access == nil || s.refresh == nil {
		e.t.Fatal("sign-in did not set both token cookies")
	}
	return s
}

func (e *testEnv) refresh(rt *http.Cookie) *httptest.ResponseRecorder {
	return e.do(req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{rt}, header: sameOriginHeader()})
}

func problemCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content type = %q, body = %s", ct, rec.Body)
	}
	var p httpx.Problem
	if err := json.NewDecoder(rec.Body).Decode(&p); err != nil {
		t.Fatal(err)
	}
	return p.Code
}

func sessionID(t *testing.T, s *Signer, access string) int64 {
	t.Helper()
	tok, err := s.parse(access, time.Now(), true)
	if err != nil {
		t.Fatal(err)
	}
	return tok.SessionID
}

func TestGoogleSignInCreatesUserAndSession(t *testing.T) {
	e := newTestEnv(t)

	authURL, signIn := e.startSignIn("/queues/7?tab=live")
	if signIn == nil || !signIn.Secure || !signIn.HttpOnly || signIn.SameSite != http.SameSiteLaxMode || signIn.Path != signInCookiePath || signIn.MaxAge != 600 {
		t.Fatalf("sign-in cookie = %+v", signIn)
	}
	u, _ := url.Parse(authURL)
	q := u.Query()
	if !strings.HasPrefix(authURL, e.idp.srv.URL+"/authorize?") || q.Get("state") == "" || q.Get("nonce") == "" || q.Get("code_challenge") == "" || q.Get("code_challenge_method") != "S256" {
		t.Fatalf("auth URL = %s", authURL)
	}
	if scopes := strings.Fields(q.Get("scope")); len(scopes) != 3 || scopes[0] != "openid" {
		t.Fatalf("scope = %q", q.Get("scope"))
	}
	if strings.Contains(signIn.Value, q.Get("state")) {
		t.Fatal("sign-in cookie is not encrypted")
	}

	rec := e.callback(authURL, signIn, nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != testAppURL+"/queues/7?tab=live" {
		t.Fatalf("callback = %d %q", rec.Code, rec.Header().Get("Location"))
	}
	if c := cookie(rec, signInCookie); c == nil || c.MaxAge >= 0 {
		t.Fatalf("sign-in cookie not cleared: %+v", c)
	}
	at, rt := cookie(rec, accessCookie), cookie(rec, refreshCookie)
	if at == nil || !at.Secure || !at.HttpOnly || at.SameSite != http.SameSiteLaxMode || at.Path != "/" || at.MaxAge != 900 {
		t.Fatalf("access cookie = %+v", at)
	}
	if rt == nil || !rt.Secure || !rt.HttpOnly || rt.SameSite != http.SameSiteStrictMode || rt.Path != "/api/v1/auth" || rt.MaxAge != int(SessionTTL/time.Second) {
		t.Fatalf("refresh cookie = %+v", rt)
	}

	users, identities, sessions := e.store.counts()
	if users != 1 || identities != 1 || sessions != 1 {
		t.Fatalf("users=%d identities=%d sessions=%d", users, identities, sessions)
	}
	user, err := e.store.GetUserByEmail(t.Context(), "jane@example.com")
	if err != nil {
		t.Fatal(err)
	}
	if user.ID.Version() != 7 || user.LastLoginAt == nil || user.AvatarUrl.String != e.idp.picture || user.DisplayName != "Jane Doe" {
		t.Fatalf("user = %+v", user)
	}
	hash := sha256.Sum256([]byte(rt.Value))
	if _, err := e.store.GetRefreshTokenByHash(t.Context(), hash[:]); err != nil {
		t.Fatalf("refresh token not stored as its SHA-256: %v", err)
	}

	parsed, _, err := jwt.NewParser().ParseUnverified(at.Value, jwt.MapClaims{})
	if err != nil {
		t.Fatal(err)
	}
	claims := parsed.Claims.(jwt.MapClaims)
	if parsed.Header["alg"] != "EdDSA" || parsed.Header["kid"] != testKeyID {
		t.Fatalf("header = %v", parsed.Header)
	}
	for _, k := range []string{"iss", "aud", "sub", "sid", "iat", "exp", "jti"} {
		if _, ok := claims[k]; !ok {
			t.Errorf("access token lacks %s", k)
		}
	}
	if claims["sub"] != user.ID.String() || claims["exp"].(float64)-claims["iat"].(float64) != 900 {
		t.Fatalf("claims = %v", claims)
	}

	me := e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{at}})
	if me.Code != http.StatusOK {
		t.Fatalf("GET /me = %d %s", me.Code, me.Body)
	}
	var body map[string]any
	_ = json.NewDecoder(me.Body).Decode(&body)
	if body["id"] != user.ID.String() || body["email"] != "jane@example.com" || body["display_name"] != "Jane Doe" || body["avatar_url"] != e.idp.picture {
		t.Fatalf("GET /me body = %v", body)
	}
	if roles, ok := body["platform_roles"].([]any); !ok || len(roles) != 0 {
		t.Fatalf("platform_roles = %v", body["platform_roles"])
	}
}

func TestGoogleSignInMatchesIdentityBySubject(t *testing.T) {
	e := newTestEnv(t)
	first := e.signIn()
	e.idp.email = "jane.new@example.com"
	second := e.signIn()

	users, identities, sessions := e.store.counts()
	if users != 1 || identities != 1 || sessions != 2 {
		t.Fatalf("users=%d identities=%d sessions=%d", users, identities, sessions)
	}
	if sessionID(t, e.signer, first.access.Value) == sessionID(t, e.signer, second.access.Value) {
		t.Fatal("second sign-in reused the session")
	}
	for _, i := range e.store.identities {
		if i.ProviderEmail.String != "jane.new@example.com" {
			t.Fatalf("identity email = %q", i.ProviderEmail.String)
		}
	}
}

func TestGoogleSignInLinksExistingUserByEmail(t *testing.T) {
	e := newTestEnv(t)
	existing, err := e.store.CreateUser(t.Context(), userParams("Jane@Example.com"))
	if err != nil {
		t.Fatal(err)
	}
	s := e.signIn()

	users, identities, _ := e.store.counts()
	if users != 1 || identities != 1 {
		t.Fatalf("users=%d identities=%d", users, identities)
	}
	tok, _ := e.signer.parse(s.access.Value, e.clock.now(), false)
	if tok.UserID != existing.ID {
		t.Fatalf("signed in as %s, want existing user %s", tok.UserID, existing.ID)
	}
}

func TestGoogleSignInFailures(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(e *testEnv)
		edit     func(url.Values)
		noCookie bool
		want     string
	}{
		{"email not verified", func(e *testEnv) { e.idp.edit = func(c jwt.MapClaims) { c["email_verified"] = false } }, nil, false, "email_not_verified&return_to=%2Fqueues%2F1"},
		{"wrong audience", func(e *testEnv) { e.idp.edit = func(c jwt.MapClaims) { c["aud"] = "someone-else" } }, nil, false, "invalid_id_token&return_to=%2Fqueues%2F1"},
		{"wrong issuer", func(e *testEnv) { e.idp.edit = func(c jwt.MapClaims) { c["iss"] = "https://evil.example" } }, nil, false, "invalid_id_token&return_to=%2Fqueues%2F1"},
		{"wrong nonce", func(e *testEnv) { e.idp.edit = func(c jwt.MapClaims) { c["nonce"] = "replayed" } }, nil, false, "invalid_id_token&return_to=%2Fqueues%2F1"},
		{"expired id token", func(e *testEnv) {
			e.idp.edit = func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }
		}, nil, false, "invalid_id_token&return_to=%2Fqueues%2F1"},
		{"state mismatch", nil, func(q url.Values) { q.Set("state", "forged") }, false, "invalid_state&return_to=%2Fqueues%2F1"},
		{"missing sign-in cookie", nil, nil, true, "invalid_state"},
		{"expired sign-in flow", func(e *testEnv) { e.clock.advance(11 * time.Minute) }, nil, false, "invalid_state"},
		{"user denied consent", nil, func(q url.Values) { q.Del("code"); q.Set("error", "access_denied") }, false, "access_denied&return_to=%2Fqueues%2F1"},
		{"missing code", nil, func(q url.Values) { q.Del("code") }, false, "invalid_request&return_to=%2Fqueues%2F1"},
		{"pkce verifier mismatch", func(e *testEnv) {
			e.idp.mu.Lock()
			defer e.idp.mu.Unlock()
			for code, g := range e.idp.grants {
				g.challenge = "wrong"
				e.idp.grants[code] = g
			}
		}, nil, false, "exchange_failed&return_to=%2Fqueues%2F1"},
		{"disabled account", func(e *testEnv) {
			u, _ := e.store.CreateUser(e.t.Context(), userParams("jane@example.com"))
			e.store.setStatus(u.ID, "disabled")
		}, nil, false, "account_disabled&return_to=%2Fqueues%2F1"},
		{"email owned by another google account", func(e *testEnv) {
			u, _ := e.store.CreateUser(e.t.Context(), userParams("jane@example.com"))
			_, _ = e.store.CreateIdentity(e.t.Context(), identityParams(u.ID, "other-sub"))
		}, nil, false, "account_conflict&return_to=%2Fqueues%2F1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			authURL, signIn := e.startSignIn("/queues/1")
			u, _ := url.Parse(authURL)
			code := e.idp.authorize(authURL)
			if tt.setup != nil {
				tt.setup(e)
			}
			q := url.Values{"state": {u.Query().Get("state")}, "code": {code}}
			if tt.edit != nil {
				tt.edit(q)
			}
			cookies := []*http.Cookie{signIn}
			if tt.noCookie {
				cookies = nil
			}
			_, _, before := e.store.counts()

			rec := e.do(req{method: http.MethodGet, path: "/api/v1/auth/google/callback?" + q.Encode(), cookies: cookies})

			if rec.Code != http.StatusFound || rec.Header().Get("Location") != testAppURL+"/sign-in?error="+tt.want {
				t.Fatalf("callback = %d %q, want error %s", rec.Code, rec.Header().Get("Location"), tt.want)
			}
			if cookie(rec, accessCookie) != nil || cookie(rec, refreshCookie) != nil {
				t.Fatal("failed sign-in set token cookies")
			}
			if c := cookie(rec, signInCookie); c == nil || c.MaxAge >= 0 {
				t.Fatal("failed sign-in did not clear the sign-in cookie")
			}
			if _, _, after := e.store.counts(); after != before {
				t.Fatalf("sessions %d -> %d", before, after)
			}
		})
	}
}

func TestSignInCookieCannotBeReplayedWithAnotherState(t *testing.T) {
	e := newTestEnv(t)
	_, signInA := e.startSignIn("")
	authURLB, _ := e.startSignIn("")

	rec := e.callback(authURLB, signInA, nil)
	if rec.Header().Get("Location") != testAppURL+"/sign-in?error=invalid_state" {
		t.Fatalf("Location = %q", rec.Header().Get("Location"))
	}

	tampered := *signInA
	tampered.Value = signInA.Value[:len(signInA.Value)-2] + "AA"
	authURLA, _ := e.startSignIn("")
	rec = e.callback(authURLA, &tampered, nil)
	if rec.Header().Get("Location") != testAppURL+"/sign-in?error=invalid_state" {
		t.Fatalf("Location = %q", rec.Header().Get("Location"))
	}
}

func TestRefreshRotatesAndDetectsReuse(t *testing.T) {
	e := newTestEnv(t)
	s := e.signIn()
	sid := sessionID(t, e.signer, s.access.Value)

	rec := e.refresh(s.refresh)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh = %d %s", rec.Code, rec.Body)
	}
	var body tokenRefreshResponse
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if d := body.AccessExpiresAt.Sub(e.clock.now()); d > AccessTokenTTL || d < AccessTokenTTL-time.Second {
		t.Fatalf("access_expires_at = %v", body.AccessExpiresAt)
	}
	if body.SessionExpiresAt.Sub(e.clock.now()) > SessionTTL || body.SessionExpiresAt.Sub(e.clock.now()) < SessionTTL-time.Minute {
		t.Fatalf("session_expires_at = %v", body.SessionExpiresAt)
	}
	rt2, at2 := cookie(rec, refreshCookie), cookie(rec, accessCookie)
	if rt2 == nil || at2 == nil || rt2.Value == s.refresh.Value {
		t.Fatal("refresh did not rotate the tokens")
	}
	if sessionID(t, e.signer, at2.Value) != sid {
		t.Fatal("rotated access token names another session")
	}

	e.clock.advance(31 * time.Second)
	reuse := e.refresh(s.refresh)
	if reuse.Code != http.StatusUnauthorized || problemCode(t, reuse) != "refresh_invalid" {
		t.Fatalf("reuse = %d", reuse.Code)
	}
	if got := e.store.session(t, sid); got.RevokedAt == nil || got.RevokeReason.String != reasonRefreshReuse {
		t.Fatalf("session after reuse = %+v", got)
	}
	if c := cookie(reuse, refreshCookie); c == nil || c.MaxAge >= 0 {
		t.Fatal("reuse did not clear the refresh cookie")
	}

	after := e.refresh(rt2)
	if after.Code != http.StatusUnauthorized || problemCode(t, after) != "refresh_invalid" {
		t.Fatalf("refresh with the newest token after reuse = %d", after.Code)
	}
}

func TestRepeatedRefreshWithinGrace(t *testing.T) {
	t.Run("answers with the same refresh token", func(t *testing.T) {
		e := newTestEnv(t)
		s := e.signIn()
		first := e.refresh(s.refresh)
		if first.Code != http.StatusOK {
			t.Fatalf("refresh = %d %s", first.Code, first.Body)
		}
		e.clock.advance(29 * time.Second)

		repeat := e.refresh(s.refresh)
		if repeat.Code != http.StatusOK {
			t.Fatalf("repeat = %d %s", repeat.Code, repeat.Body)
		}
		rt := cookie(repeat, refreshCookie)
		if rt == nil || rt.Value != cookie(first, refreshCookie).Value {
			t.Fatal("repeat did not return the token from the first refresh")
		}
		at := cookie(repeat, accessCookie)
		if at == nil || sessionID(t, e.signer, at.Value) != sessionID(t, e.signer, s.access.Value) {
			t.Fatal("repeat did not set an access token for the same session")
		}
		if me := e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{at}}); me.Code != http.StatusOK {
			t.Fatalf("access token from the repeat = %d", me.Code)
		}
		e.clock.advance(time.Hour)
		if next := e.refresh(rt); next.Code != http.StatusOK {
			t.Fatalf("refresh with the repeated token = %d %s", next.Code, next.Body)
		}
	})

	tests := []struct {
		name       string
		prepare    func(e *testEnv, next *http.Cookie)
		wantCode   string
		wantReason string
	}{
		{"next token already used", func(e *testEnv, next *http.Cookie) {
			if rec := e.refresh(next); rec.Code != http.StatusOK {
				e.t.Fatalf("refresh = %d", rec.Code)
			}
		}, "refresh_invalid", reasonRefreshReuse},
		{"after 30 seconds", func(e *testEnv, _ *http.Cookie) {
			e.clock.advance(30 * time.Second)
		}, "refresh_invalid", reasonRefreshReuse},
		{"next token issued under another key", func(e *testEnv, _ *http.Cookie) {
			e.svc.refreshKey = make([]byte, 32)
		}, "refresh_invalid", reasonRefreshReuse},
		{"signed out", func(e *testEnv, next *http.Cookie) {
			if rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/logout", cookies: []*http.Cookie{next}, header: sameOriginHeader()}); rec.Code != http.StatusNoContent {
				e.t.Fatalf("logout = %d", rec.Code)
			}
		}, "refresh_invalid", reasonSignOut},
		{"disabled account", func(e *testEnv, _ *http.Cookie) {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
		}, "account_disabled", reasonAccountDisabled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			sid := sessionID(t, e.signer, s.access.Value)
			tt.prepare(e, cookie(e.refresh(s.refresh), refreshCookie))

			rec := e.refresh(s.refresh)
			if rec.Code != http.StatusUnauthorized || problemCode(t, rec) != tt.wantCode {
				t.Fatalf("repeat = %d, want 401 %s", rec.Code, tt.wantCode)
			}
			if c := cookie(rec, refreshCookie); c == nil || c.MaxAge >= 0 {
				t.Fatal("repeat did not clear the refresh cookie")
			}
			if got := e.store.session(t, sid); got.RevokedAt == nil || got.RevokeReason.String != tt.wantReason {
				t.Fatalf("session = %+v, want reason %s", got, tt.wantReason)
			}
		})
	}
}

func TestRefreshFailures(t *testing.T) {
	tests := []struct {
		name       string
		prepare    func(e *testEnv, s session) req
		wantStatus int
		wantCode   string
	}{
		{"no cookie", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", header: sameOriginHeader()}
		}, 401, "refresh_invalid"},
		{"unknown token", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{{Name: refreshCookie, Value: strings.Repeat("A", 43)}}, header: sameOriginHeader()}
		}, 401, "refresh_invalid"},
		{"malformed token", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{{Name: refreshCookie, Value: "short"}}, header: sameOriginHeader()}
		}, 401, "refresh_invalid"},
		{"cross-origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: map[string]string{"Origin": "https://evil.test"}}
		}, 403, "origin_mismatch"},
		{"no origin headers", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}}
		}, 403, "origin_mismatch"},
		{"session past 30 days", func(e *testEnv, s session) req {
			e.clock.advance(SessionTTL + time.Second)
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: sameOriginHeader()}
		}, 401, "refresh_invalid"},
		{"revoked session", func(e *testEnv, s session) req {
			_, _ = e.store.RevokeAuthSession(e.t.Context(), revokeParams(sessionID(e.t, e.signer, s.access.Value)))
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: sameOriginHeader()}
		}, 401, "refresh_invalid"},
		{"disabled account", func(e *testEnv, s session) req {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: sameOriginHeader()}
		}, 401, "account_disabled"},
		{"disabled account with its session revoked", func(e *testEnv, s session) req {
			_, _ = e.store.RevokeAuthSession(e.t.Context(), revokeParams(sessionID(e.t, e.signer, s.access.Value)))
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: sameOriginHeader()}
		}, 401, "account_disabled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			rec := e.do(tt.prepare(e, s))
			if rec.Code != tt.wantStatus || problemCode(t, rec) != tt.wantCode {
				t.Fatalf("refresh = %d, want %d %s", rec.Code, tt.wantStatus, tt.wantCode)
			}
		})
	}

	t.Run("disabled account revokes the session", func(t *testing.T) {
		e := newTestEnv(t)
		s := e.signIn()
		for id := range e.store.users {
			e.store.setStatus(id, "disabled")
		}
		e.refresh(s.refresh)
		if got := e.store.session(t, sessionID(t, e.signer, s.access.Value)); got.RevokeReason.String != reasonAccountDisabled {
			t.Fatalf("session = %+v", got)
		}
	})
}

func TestRequireUser(t *testing.T) {
	otherKey := func() *Signer {
		_, k, _ := ed25519.GenerateKey(rand.Reader)
		return NewSigner(k, testKeyID, testIssuer, testAudience)
	}

	tests := []struct {
		name       string
		prepare    func(e *testEnv, s session) req
		wantStatus int
		wantCode   string
	}{
		{"no token", func(e *testEnv, s session) req {
			return req{method: http.MethodGet, path: "/api/v1/me"}
		}, 401, "unauthenticated"},
		{"cookie", func(e *testEnv, s session) req {
			return req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}
		}, 200, ""},
		{"bearer", func(e *testEnv, s session) req {
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Bearer " + s.access.Value}}
		}, 200, ""},
		{"malformed authorization header", func(e *testEnv, s session) req {
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Basic " + s.access.Value}}
		}, 401, "unauthenticated"},
		{"expired", func(e *testEnv, s session) req {
			e.clock.advance(AccessTokenTTL + time.Second)
			return req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}
		}, 401, "token_expired"},
		{"signed by another key", func(e *testEnv, s session) req {
			tok, _, _ := otherKey().issue(uuid.Must(uuid.NewV7()), 1, e.clock.now())
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Bearer " + tok}}
		}, 401, "unauthenticated"},
		{"wrong kid", func(e *testEnv, s session) req {
			signer := *e.signer
			signer.keyID = "old-key"
			tok, _, _ := signer.issue(uuid.Must(uuid.NewV7()), 1, e.clock.now())
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Bearer " + tok}}
		}, 401, "unauthenticated"},
		{"wrong audience", func(e *testEnv, s session) req {
			signer := *e.signer
			signer.audience = "other"
			tok, _, _ := signer.issue(uuid.Must(uuid.NewV7()), 1, e.clock.now())
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Bearer " + tok}}
		}, 401, "unauthenticated"},
		{"none algorithm", func(e *testEnv, s session) req {
			tok, _ := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{"iss": testIssuer, "aud": testAudience, "sub": uuid.NewString(), "sid": "1", "exp": time.Now().Add(time.Hour).Unix()}).SignedString(jwt.UnsafeAllowNoneSignatureType)
			return req{method: http.MethodGet, path: "/api/v1/me", header: map[string]string{"Authorization": "Bearer " + tok}}
		}, 401, "unauthenticated"},
		{"disabled account", func(e *testEnv, s session) req {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}
		}, 401, "account_disabled"},
		{"cookie write without origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{s.access}}
		}, 403, "origin_mismatch"},
		{"cookie write from another origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{s.access}, header: map[string]string{"Origin": "https://evil.test", "Sec-Fetch-Site": "cross-site"}}
		}, 403, "origin_mismatch"},
		{"cookie write cross-site fetch metadata", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{s.access}, header: map[string]string{"Sec-Fetch-Site": "same-site"}}
		}, 403, "origin_mismatch"},
		{"cookie write from app origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{s.access}, header: sameOriginHeader()}
		}, 204, ""},
		{"cookie write same-origin fetch metadata", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{s.access}, header: map[string]string{"Sec-Fetch-Site": "same-origin"}}
		}, 204, ""},
		{"bearer write skips origin check", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout-all", header: map[string]string{"Authorization": "Bearer " + s.access.Value, "Origin": "https://evil.test"}}
		}, 204, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			rec := e.do(tt.prepare(e, s))
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantCode != "" && problemCode(t, rec) != tt.wantCode {
				t.Fatalf("code mismatch, want %s", tt.wantCode)
			}
		})
	}
}

func optionalProbe(w http.ResponseWriter, r *http.Request) {
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	_, _ = io.WriteString(w, p.User.ID.String())
}

func TestOptionalUser(t *testing.T) {
	tests := []struct {
		name       string
		prepare    func(e *testEnv, s session) req
		wantStatus int
		wantCode   string
	}{
		{"no credentials is a guest", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional"}
		}, 204, ""},
		{"bearer", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Bearer " + s.access.Value}}
		}, 200, ""},
		{"cookie read without origin", func(e *testEnv, s session) req {
			return req{method: http.MethodGet, path: "/optional", cookies: []*http.Cookie{s.access}}
		}, 200, ""},
		{"cookie write from app origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", cookies: []*http.Cookie{s.access}, header: sameOriginHeader()}
		}, 200, ""},
		{"cookie write without origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", cookies: []*http.Cookie{s.access}}
		}, 403, "origin_mismatch"},
		{"cookie write from another origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", cookies: []*http.Cookie{s.access}, header: map[string]string{"Origin": "https://evil.test"}}
		}, 403, "origin_mismatch"},
		{"bearer write skips origin check", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Bearer " + s.access.Value, "Origin": "https://evil.test"}}
		}, 200, ""},
		{"expired", func(e *testEnv, s session) req {
			e.clock.advance(AccessTokenTTL + time.Second)
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Bearer " + s.access.Value}}
		}, 401, "token_expired"},
		{"disabled account", func(e *testEnv, s session) req {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Bearer " + s.access.Value}}
		}, 401, "account_disabled"},
		{"garbage token", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Bearer not-a-jwt"}}
		}, 401, "unauthenticated"},
		{"malformed authorization header", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/optional", header: map[string]string{"Authorization": "Basic " + s.access.Value}}
		}, 401, "unauthenticated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			rec := e.do(tt.prepare(e, s))
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantCode != "" && problemCode(t, rec) != tt.wantCode {
				t.Fatalf("code mismatch, want %s", tt.wantCode)
			}
			if tt.wantStatus == http.StatusOK {
				if _, err := uuid.Parse(rec.Body.String()); err != nil {
					t.Fatalf("principal not set: %q", rec.Body)
				}
			}
		})
	}
}

func TestLogout(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(e *testEnv, s session) req
	}{
		{"access cookie", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout", cookies: []*http.Cookie{s.access, s.refresh}, header: sameOriginHeader()}
		}},
		{"expired access cookie", func(e *testEnv, s session) req {
			e.clock.advance(time.Hour)
			return req{method: http.MethodPost, path: "/api/v1/auth/logout", cookies: []*http.Cookie{s.access}, header: sameOriginHeader()}
		}},
		{"refresh cookie only", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout", cookies: []*http.Cookie{s.refresh}, header: sameOriginHeader()}
		}},
		{"bearer", func(e *testEnv, s session) req {
			return req{method: http.MethodPost, path: "/api/v1/auth/logout", header: map[string]string{"Authorization": "Bearer " + s.access.Value}}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			sid := sessionID(t, e.signer, s.access.Value)

			rec := e.do(tt.prepare(e, s))
			if rec.Code != http.StatusNoContent {
				t.Fatalf("logout = %d %s", rec.Code, rec.Body)
			}
			for _, name := range []string{accessCookie, refreshCookie} {
				if c := cookie(rec, name); c == nil || c.MaxAge >= 0 {
					t.Errorf("logout did not clear %s", name)
				}
			}
			if got := e.store.session(t, sid); got.RevokedAt == nil || got.RevokeReason.String != reasonSignOut {
				t.Fatalf("session = %+v", got)
			}
			if rec := e.refresh(s.refresh); rec.Code != http.StatusUnauthorized {
				t.Fatalf("refresh after logout = %d", rec.Code)
			}
		})
	}

	t.Run("no credentials", func(t *testing.T) {
		e := newTestEnv(t)
		rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/logout", header: sameOriginHeader()})
		if rec.Code != http.StatusUnauthorized || problemCode(t, rec) != "unauthenticated" {
			t.Fatalf("logout = %d", rec.Code)
		}
	})

	t.Run("cross-origin", func(t *testing.T) {
		e := newTestEnv(t)
		s := e.signIn()
		rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/logout", cookies: []*http.Cookie{s.access, s.refresh}, header: map[string]string{"Origin": "https://evil.test"}})
		if rec.Code != http.StatusForbidden || problemCode(t, rec) != "origin_mismatch" {
			t.Fatalf("logout = %d", rec.Code)
		}
		if got := e.store.session(t, sessionID(t, e.signer, s.access.Value)); got.RevokedAt != nil {
			t.Fatal("cross-origin logout revoked the session")
		}
	})
}

func TestLogoutAllRevokesEverySession(t *testing.T) {
	e := newTestEnv(t)
	laptop := e.signIn()
	phone := e.signIn()

	rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/logout-all", cookies: []*http.Cookie{laptop.access}, header: sameOriginHeader()})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("logout-all = %d %s", rec.Code, rec.Body)
	}
	for _, s := range []session{laptop, phone} {
		if got := e.store.session(t, sessionID(t, e.signer, s.access.Value)); got.RevokeReason.String != reasonSignOutAll {
			t.Fatalf("session = %+v", got)
		}
		if rec := e.refresh(s.refresh); rec.Code != http.StatusUnauthorized {
			t.Fatalf("refresh after logout-all = %d", rec.Code)
		}
	}
}

func TestSafeReturnTo(t *testing.T) {
	tests := map[string]string{
		"":                             defaultReturnTo,
		"/":                            defaultReturnTo,
		"/queues/1?tab=live":           "/queues/1?tab=live",
		"//evil.com":                   defaultReturnTo,
		"/\\evil.com":                  defaultReturnTo,
		"/\t/evil.com":                 defaultReturnTo,
		"/a\nb":                        defaultReturnTo,
		"/a\\b":                        defaultReturnTo,
		"https://evil.com":             defaultReturnTo,
		"evil.com":                     defaultReturnTo,
		"/" + strings.Repeat("a", 512): defaultReturnTo,
	}
	for in, want := range tests {
		if got := safeReturnTo(in); got != want {
			t.Errorf("safeReturnTo(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestProfileShaping(t *testing.T) {
	names := []struct{ name, email, want string }{
		{"Jane Doe", "jane@example.com", "Jane Doe"},
		{"  Jane \n  Doe ", "jane@example.com", "Jane Doe"},
		{"Al", "alfred@example.com", "alfred"},
		{"", "jo@example.com", fallbackDisplayName},
		{strings.Repeat("é", 100), "x@example.com", strings.Repeat("é", 80)},
	}
	for _, n := range names {
		if got := displayName(n.name, n.email); got != n.want {
			t.Errorf("displayName(%q, %q) = %q, want %q", n.name, n.email, got, n.want)
		}
	}
	if avatarURL("http://example.com/a.png").Valid || avatarURL("https://x/"+strings.Repeat("a", 2048)).Valid || !avatarURL("https://x/a.png").Valid {
		t.Error("avatarURL accepted a non-https or oversized URL")
	}
	if ua := userAgentText(strings.Repeat("ü", 600) + "\x00"); len([]rune(ua.String)) != 512 {
		t.Errorf("user agent length = %d", len([]rune(ua.String)))
	}
	if userAgentText("").Valid {
		t.Error("empty user agent stored")
	}
}

func TestInternalErrorAnswersTimeoutAfterDeadline(t *testing.T) {
	h := &Handler{logger: zap.NewNop().Sugar()}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()

	rec := httptest.NewRecorder()
	h.internalError(rec, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx), "op", context.DeadlineExceeded)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if code := problemCode(t, rec); code != "timeout" {
		t.Fatalf("code = %q, want timeout", code)
	}

	rec = httptest.NewRecorder()
	h.internalError(rec, httptest.NewRequest(http.MethodGet, "/", nil), "op", errors.New("boom"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if code := problemCode(t, rec); code != "internal_error" {
		t.Fatalf("code = %q, want internal_error", code)
	}
}

func previewHeader() map[string]string { return map[string]string{"X-Forwarded-Host": testPreviewHost} }

type previewSignIn struct {
	binding  *http.Cookie
	authURL  string
	signIn   *http.Cookie
	callback *httptest.ResponseRecorder
	code     string
}

func (e *testEnv) startPreviewSignIn(returnTo string) previewSignIn {
	e.t.Helper()
	rec := e.do(req{method: http.MethodGet, path: "/api/v1/auth/google/start?return_to=" + url.QueryEscape(returnTo), header: previewHeader()})
	loc := rec.Header().Get("Location")
	if rec.Code != http.StatusFound || !strings.HasPrefix(loc, testAppURL+googleStartPath+"?handoff=") {
		e.t.Fatalf("preview start = %d %s", rec.Code, loc)
	}
	binding := cookie(rec, handoffCookie)
	if binding == nil || binding.Path != handoffPath || cookie(rec, signInCookie) != nil {
		e.t.Fatalf("preview start cookies = %v", rec.Result().Cookies())
	}

	u, _ := url.Parse(loc)
	rec = e.do(req{method: http.MethodGet, path: u.RequestURI()})
	if rec.Code != http.StatusFound {
		e.t.Fatalf("home start = %d %s", rec.Code, rec.Header().Get("Location"))
	}
	authURL := rec.Header().Get("Location")
	return previewSignIn{binding: binding, authURL: authURL, signIn: cookie(rec, signInCookie)}
}

func (e *testEnv) finishGoogle(p *previewSignIn) {
	e.t.Helper()
	p.callback = e.callback(p.authURL, p.signIn, nil)
	loc := p.callback.Header().Get("Location")
	prefix := testPreviewOrigin + handoffPath + "?code="
	if p.callback.Code != http.StatusFound || !strings.HasPrefix(loc, prefix) {
		e.t.Fatalf("callback = %d %s", p.callback.Code, loc)
	}
	if cookie(p.callback, accessCookie) != nil || cookie(p.callback, refreshCookie) != nil {
		e.t.Fatal("callback set token cookies on the home origin during a handoff")
	}
	p.code, _ = url.QueryUnescape(strings.TrimPrefix(loc, prefix))
}

func (e *testEnv) handoff(code string, binding *http.Cookie, header map[string]string) *httptest.ResponseRecorder {
	return e.do(req{method: http.MethodGet, path: handoffPath + "?code=" + url.QueryEscape(code), cookies: []*http.Cookie{binding}, header: header})
}

func TestPreviewSignInHandsOffToThePreviewOrigin(t *testing.T) {
	e := newTestEnv(t)
	p := e.startPreviewSignIn("/queues/7")
	e.finishGoogle(&p)

	rec := e.handoff(p.code, p.binding, previewHeader())
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != testPreviewOrigin+"/queues/7" {
		t.Fatalf("handoff = %d %s", rec.Code, rec.Header().Get("Location"))
	}
	access, refresh := cookie(rec, accessCookie), cookie(rec, refreshCookie)
	if access == nil || refresh == nil {
		t.Fatal("handoff did not set both token cookies")
	}
	if c := cookie(rec, handoffCookie); c == nil || c.MaxAge >= 0 {
		t.Fatal("handoff did not clear the binding cookie")
	}
	if rec := e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{access}}); rec.Code != http.StatusOK {
		t.Fatalf("me after handoff = %d", rec.Code)
	}
	if rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{refresh}, header: map[string]string{"Origin": testPreviewOrigin}}); rec.Code != http.StatusOK {
		t.Fatalf("refresh from preview origin = %d %s", rec.Code, rec.Body)
	}
}

func TestHandoffRejections(t *testing.T) {
	tests := []struct {
		name string
		run  func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder
		want string
	}{
		{"missing binding cookie", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			return e.handoff(p.code, nil, previewHeader())
		}, testPreviewOrigin + "/sign-in?error=invalid_handoff"},
		{"wrong binding cookie", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			return e.handoff(p.code, &http.Cookie{Name: handoffCookie, Value: "guess"}, previewHeader())
		}, testPreviewOrigin + "/sign-in?error=invalid_handoff"},
		{"code used on another origin", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			return e.handoff(p.code, p.binding, nil)
		}, testAppURL + "/sign-in?error=invalid_handoff"},
		{"expired code", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			e.clock.advance(handoffCodeTTL + time.Second)
			return e.handoff(p.code, p.binding, previewHeader())
		}, testPreviewOrigin + "/sign-in?error=invalid_handoff"},
		{"tampered code", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			return e.handoff(p.code[:len(p.code)-2]+"AA", p.binding, previewHeader())
		}, testPreviewOrigin + "/sign-in?error=invalid_handoff"},
		{"disabled account", func(e *testEnv, p previewSignIn) *httptest.ResponseRecorder {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return e.handoff(p.code, p.binding, previewHeader())
		}, testPreviewOrigin + "/sign-in?error=account_disabled&return_to=%2Fqueues%2F7"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			p := e.startPreviewSignIn("/queues/7")
			e.finishGoogle(&p)
			_, _, before := e.store.counts()

			rec := tt.run(e, p)
			if rec.Code != http.StatusFound || rec.Header().Get("Location") != tt.want {
				t.Fatalf("handoff = %d %s, want %s", rec.Code, rec.Header().Get("Location"), tt.want)
			}
			if cookie(rec, accessCookie) != nil {
				t.Fatal("rejected handoff set token cookies")
			}
			if _, _, after := e.store.counts(); after != before {
				t.Fatalf("sessions %d -> %d after a rejected handoff", before, after)
			}
		})
	}
}

func TestPreviewSignInErrorsReturnToThePreview(t *testing.T) {
	e := newTestEnv(t)
	p := e.startPreviewSignIn("/")
	rec := e.callback(p.authURL, p.signIn, func(q url.Values) { q.Del("code"); q.Set("error", "access_denied") })
	if want := testPreviewOrigin + "/sign-in?error=access_denied"; rec.Header().Get("Location") != want {
		t.Fatalf("callback error = %s, want %s", rec.Header().Get("Location"), want)
	}
}

func TestFailedSignInKeepsTheReturnPath(t *testing.T) {
	cancel := func(q url.Values) { q.Del("code"); q.Set("error", "access_denied") }
	flows := map[string]struct {
		run  func(e *testEnv, returnTo string) *httptest.ResponseRecorder
		want string
	}{
		"cancelled": {func(e *testEnv, returnTo string) *httptest.ResponseRecorder {
			authURL, signIn := e.startSignIn(returnTo)
			return e.callback(authURL, signIn, cancel)
		}, testAppURL + "/sign-in?error=access_denied"},
		"cancelled from a preview": {func(e *testEnv, returnTo string) *httptest.ResponseRecorder {
			p := e.startPreviewSignIn(returnTo)
			return e.callback(p.authURL, p.signIn, cancel)
		}, testPreviewOrigin + "/sign-in?error=access_denied"},
		"refused at start": {func(e *testEnv, returnTo string) *httptest.ResponseRecorder {
			return e.do(req{method: http.MethodGet, path: googleStartPath + "?handoff=bogus&return_to=" + url.QueryEscape(returnTo)})
		}, testAppURL + "/sign-in?error=invalid_handoff"},
	}
	paths := map[string]string{
		"/q/abc123def456":  "&return_to=%2Fq%2Fabc123def456",
		"https://evil.com": "",
		"//evil.com":       "",
		"/\t/evil.com":     "",
	}
	for name, flow := range flows {
		for returnTo, suffix := range paths {
			t.Run(fmt.Sprintf("%s %q", name, returnTo), func(t *testing.T) {
				rec := flow.run(newTestEnv(t), returnTo)
				if got, want := rec.Header().Get("Location"), flow.want+suffix; rec.Code != http.StatusFound || got != want {
					t.Errorf("sign-in error = %d %s, want %s", rec.Code, got, want)
				}
			})
		}
	}
}

func TestTamperedHandoffRequestIsRejectedAtStart(t *testing.T) {
	e := newTestEnv(t)
	rec := e.do(req{method: http.MethodGet, path: googleStartPath + "?handoff=bogus"})
	if want := testAppURL + "/sign-in?error=invalid_handoff"; rec.Code != http.StatusFound || rec.Header().Get("Location") != want {
		t.Fatalf("start = %d %s, want %s", rec.Code, rec.Header().Get("Location"), want)
	}
	if cookie(rec, signInCookie) != nil {
		t.Fatal("rejected start set a sign-in cookie")
	}
}

func TestOriginCheckAcceptsExtraOrigins(t *testing.T) {
	for origin, want := range map[string]int{
		testAppURL:                          http.StatusOK,
		testPreviewOrigin:                   http.StatusOK,
		"https://web-abc-evil.preview.test": http.StatusForbidden,
		"https://evil.test":                 http.StatusForbidden,
	} {
		e := newTestEnv(t)
		s := e.signIn()
		rec := e.do(req{method: http.MethodPost, path: "/api/v1/auth/refresh", cookies: []*http.Cookie{s.refresh}, header: map[string]string{"Origin": origin}})
		if rec.Code != want {
			t.Errorf("refresh with Origin %s = %d, want %d", origin, rec.Code, want)
		}
	}
}

func TestAuthenticateReportsTheAccessTokenExpiry(t *testing.T) {
	e := newTestEnv(t)
	issued := e.clock.now()
	s := e.signIn()
	p, err := e.svc.Authenticate(t.Context(), s.access.Value)
	if err != nil {
		t.Fatal(err)
	}
	want := issued.Add(AccessTokenTTL).Truncate(time.Second)
	if !p.AccessExpiresAt.Equal(want) {
		t.Fatalf("access expires at %s, want %s", p.AccessExpiresAt, want)
	}
}

func TestTokenUser(t *testing.T) {
	bearer := func(token string) map[string]string { return map[string]string{"Authorization": "Bearer " + token} }
	tests := []struct {
		name    string
		prepare func(e *testEnv, s session, user uuid.UUID) req
		want    bool
	}{
		{"bearer", func(e *testEnv, s session, _ uuid.UUID) req {
			return req{header: bearer(s.access.Value)}
		}, true},
		{"cookie", func(e *testEnv, s session, _ uuid.UUID) req {
			return req{cookies: []*http.Cookie{s.access}}
		}, true},
		{"expired", func(e *testEnv, s session, _ uuid.UUID) req {
			e.clock.advance(AccessTokenTTL + time.Second)
			return req{header: bearer(s.access.Value)}
		}, false},
		{"signed by another key, naming a real user", func(e *testEnv, s session, user uuid.UUID) req {
			_, key, _ := ed25519.GenerateKey(rand.Reader)
			token, _, _ := NewSigner(key, testKeyID, testIssuer, testAudience).issue(user, 1, e.clock.now())
			return req{header: bearer(token)}
		}, false},
		{"no token", func(e *testEnv, s session, _ uuid.UUID) req {
			return req{}
		}, false},
		{"malformed authorization header beside a valid cookie", func(e *testEnv, s session, _ uuid.UUID) req {
			return req{header: map[string]string{"Authorization": "Basic " + s.access.Value}, cookies: []*http.Cookie{s.access}}
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			p, err := e.svc.Authenticate(t.Context(), s.access.Value)
			if err != nil {
				t.Fatal(err)
			}
			in := tt.prepare(e, s, p.User.ID)
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			for _, c := range in.cookies {
				r.AddCookie(&http.Cookie{Name: c.Name, Value: c.Value})
			}
			for k, v := range in.header {
				r.Header.Set(k, v)
			}
			reads := e.store.userReads

			got, ok := e.h.TokenUser(r)

			want := uuid.Nil
			if tt.want {
				want = p.User.ID
			}
			if got != want || ok != tt.want {
				t.Fatalf("TokenUser = %v, %v, want %v, %v", got, ok, want, tt.want)
			}
			if e.store.userReads != reads {
				t.Fatal("TokenUser read the user from the database")
			}
		})
	}
}

func paddedToken(t *testing.T, e *testEnv, access string, pad int) string {
	t.Helper()
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(access, claims); err != nil {
		t.Fatal(err)
	}
	claims["pad"] = strings.Repeat("a", pad)
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = testKeyID
	signed, err := token.SignedString(e.signer.key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func TestOversizedAccessTokenIsRefused(t *testing.T) {
	e := newTestEnv(t)
	access := e.signIn().access.Value
	short := paddedToken(t, e, access, 100)
	long := paddedToken(t, e, access, maxAccessTokenLen)
	if len(short) > maxAccessTokenLen || len(long) <= maxAccessTokenLen {
		t.Fatalf("token lengths = %d, %d, want one each side of %d", len(short), len(long), maxAccessTokenLen)
	}
	protected := e.h.RequireUser(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	for _, tt := range []struct {
		name     string
		token    string
		accepted bool
	}{
		{"within the limit", short, true},
		{"over the limit", long, false},
	} {
		for carrier, set := range map[string]func(*http.Request, string){
			"header": func(r *http.Request, token string) { r.Header.Set("Authorization", "Bearer "+token) },
			"cookie": func(r *http.Request, token string) { r.AddCookie(&http.Cookie{Name: accessCookie, Value: token}) },
		} {
			t.Run(tt.name+" in the "+carrier, func(t *testing.T) {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				set(r, tt.token)
				if _, ok := e.h.TokenUser(r); ok != tt.accepted {
					t.Errorf("TokenUser ok = %v, want %v", ok, tt.accepted)
				}
				rec := httptest.NewRecorder()
				protected.ServeHTTP(rec, r)
				if tt.accepted {
					if rec.Code != http.StatusOK {
						t.Errorf("RequireUser = %d %s, want 200", rec.Code, rec.Body)
					}
					return
				}
				if rec.Code != http.StatusUnauthorized || problemCode(t, rec) != "unauthenticated" {
					t.Errorf("RequireUser = %d %s, want 401 unauthenticated", rec.Code, rec.Body)
				}
			})
		}
	}
}

type signUps struct {
	allowed bool
	clients []string
}

func (s *signUps) allow(_ context.Context, client string) bool {
	s.clients = append(s.clients, client)
	return s.allowed
}

func (e *testEnv) limitSignUps(allowed bool) *signUps {
	s := &signUps{allowed: allowed}
	e.svc.WithSignUpLimit(s.allow)
	return s
}

func wantSignUpRefused(t *testing.T, e *testEnv, rec *httptest.ResponseRecorder, origin, returnTo string) {
	t.Helper()
	want := origin + "/sign-in?error=rate_limited"
	if returnTo != "" {
		want += "&return_to=" + url.QueryEscape(returnTo)
	}
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != want {
		t.Errorf("callback = %d %s, want %s", rec.Code, rec.Header().Get("Location"), want)
	}
	if cookie(rec, accessCookie) != nil || cookie(rec, refreshCookie) != nil {
		t.Error("a refused sign-up set token cookies")
	}
	if users, identities, sessions := e.store.counts(); users != 0 || identities != 0 || sessions != 0 {
		t.Errorf("a refused sign-up left users=%d identities=%d sessions=%d", users, identities, sessions)
	}
}

func TestSignUpLimit(t *testing.T) {
	e := newTestEnv(t)
	core, logs := observer.New(zap.DebugLevel)
	e.h.logger = zap.New(core).Sugar()
	e.limitSignUps(false)

	authURL, signIn := e.startSignIn("/queues/1")
	wantSignUpRefused(t, e, e.callback(authURL, signIn, nil), testAppURL, "/queues/1")
	entries := logs.All()
	if len(entries) != 1 || entries[0].Level != zap.InfoLevel || entries[0].ContextMap()["code"] != "rate_limited" {
		t.Fatalf("log entries = %+v", entries)
	}
	if logged := fmt.Sprint(entries[0].Message, entries[0].ContextMap()); strings.Contains(logged, e.idp.email) || strings.Contains(logged, "192.0.2.1") {
		t.Errorf("the refusal logged the email or the IP: %s", logged)
	}

	allowed := e.limitSignUps(true)
	e.signIn()
	e.signIn()
	if !slices.Equal(allowed.clients, []string{"192.0.2.1"}) {
		t.Errorf("sign-ups counted for %v, want one for 192.0.2.1", allowed.clients)
	}
}

func TestSignUpsCountPerIPv6Subnet(t *testing.T) {
	e := newTestEnv(t)
	refused := e.limitSignUps(false)
	authURL, signIn := e.startSignIn("")
	u, err := url.Parse(authURL)
	if err != nil {
		t.Fatal(err)
	}
	q := url.Values{"state": {u.Query().Get("state")}, "code": {e.idp.authorize(authURL)}}

	rec := e.do(req{method: http.MethodGet, path: "/api/v1/auth/google/callback?" + q.Encode(), cookies: []*http.Cookie{signIn}, remoteAddr: "[2001:db8:1:2:aaaa::1]:1234"})

	wantSignUpRefused(t, e, rec, testAppURL, "")
	if want := []string{"2001:db8:1:2::/64"}; !slices.Equal(refused.clients, want) {
		t.Errorf("sign-ups counted for %v, want %v", refused.clients, want)
	}
}

func TestSignUpLimitIgnoresReturningUsers(t *testing.T) {
	existing := func(e *testEnv) uuid.UUID {
		u, err := e.store.CreateUser(t.Context(), userParams("jane@example.com"))
		if err != nil {
			t.Fatal(err)
		}
		return u.ID
	}
	link := func(e *testEnv, id uuid.UUID) {
		if _, err := e.store.CreateIdentity(t.Context(), identityParams(id, e.idp.subject)); err != nil {
			t.Fatal(err)
		}
	}
	for name, tt := range map[string]struct {
		setup func(e *testEnv)
		want  string
	}{
		"known identity":                      {func(e *testEnv) { link(e, existing(e)) }, "/"},
		"new identity for a known email":      {func(e *testEnv) { existing(e) }, "/"},
		"disabled user":                       {func(e *testEnv) { id := existing(e); link(e, id); e.store.setStatus(id, "disabled") }, "/sign-in?error=account_disabled"},
		"new identity for a disabled account": {func(e *testEnv) { e.store.setStatus(existing(e), "disabled") }, "/sign-in?error=account_disabled"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTestEnv(t)
			tt.setup(e)
			refused := e.limitSignUps(false)

			authURL, signIn := e.startSignIn("")
			rec := e.callback(authURL, signIn, nil)
			if got, want := rec.Header().Get("Location"), testAppURL+tt.want; got != want {
				t.Errorf("callback = %d %s, want %s", rec.Code, got, want)
			}
			if len(refused.clients) != 0 {
				t.Errorf("counted as a sign-up for %v", refused.clients)
			}
		})
	}
}

func TestPreviewSignUpLimit(t *testing.T) {
	e := newTestEnv(t)
	e.limitSignUps(false)
	p := e.startPreviewSignIn("/queues/7")
	wantSignUpRefused(t, e, e.callback(p.authURL, p.signIn, nil), testPreviewOrigin, "/queues/7")

	allowed := e.limitSignUps(true)
	p = e.startPreviewSignIn("/queues/7")
	e.finishGoogle(&p)
	if rec := e.handoff(p.code, p.binding, previewHeader()); rec.Header().Get("Location") != testPreviewOrigin+"/queues/7" {
		t.Fatalf("handoff = %d %s", rec.Code, rec.Header().Get("Location"))
	}
	if !slices.Equal(allowed.clients, []string{"192.0.2.1"}) {
		t.Errorf("sign-ups counted for %v, want one for 192.0.2.1", allowed.clients)
	}

	refused := e.limitSignUps(false)
	p = e.startPreviewSignIn("/queues/7")
	e.finishGoogle(&p)
	if len(refused.clients) != 0 {
		t.Errorf("a returning user counted as a sign-up for %v", refused.clients)
	}
}
