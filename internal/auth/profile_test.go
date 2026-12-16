package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/jackc/pgx/v5"
)

func (e *testEnv) patchMe(header map[string]string, cookies []*http.Cookie, body string) *httptest.ResponseRecorder {
	e.t.Helper()
	return e.do(req{method: http.MethodPatch, path: "/api/v1/me", header: header, cookies: cookies, body: body})
}

func bearer(s session) map[string]string {
	return map[string]string{"Authorization": "Bearer " + s.access.Value, "Content-Type": "application/merge-patch+json"}
}

func decodeUser(t *testing.T, rec *httptest.ResponseRecorder) userResponse {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q", cc)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"id", "email", "display_name", "avatar_url", "platform_roles", "created_at"} {
		if _, ok := raw[k]; !ok {
			t.Fatalf("response has no %s: %s", k, rec.Body)
		}
	}
	var u userResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &u); err != nil {
		t.Fatal(err)
	}
	return u
}

func TestUpdateMeChangesTheDisplayName(t *testing.T) {
	e := newTestEnv(t)
	s := e.signIn()

	u := decodeUser(t, e.patchMe(bearer(s), nil, `{"display_name": "  Ada \t  Lovelace  "}`))
	if u.DisplayName != "Ada Lovelace" {
		t.Fatalf("display_name = %q", u.DisplayName)
	}
	if u.PlatformRoles == nil {
		t.Fatal("platform_roles is null")
	}
	got := decodeUser(t, e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}))
	if got.DisplayName != "Ada Lovelace" || got.ID != u.ID {
		t.Fatalf("GET /me = %+v", got)
	}

	u = decodeUser(t, e.patchMe(sameOriginHeader(), []*http.Cookie{s.access}, `{"display_name": "Grace"}`))
	if u.DisplayName != "Grace" {
		t.Fatalf("cookie patch display_name = %q", u.DisplayName)
	}

	for _, name := range []string{"Ünï", strings.Repeat("é", 80)} {
		u = decodeUser(t, e.patchMe(bearer(s), nil, `{"display_name": "`+name+`"}`))
		if u.DisplayName != name {
			t.Fatalf("display_name = %q, want %q", u.DisplayName, name)
		}
	}
}

func TestUpdateMeRejections(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		wantStatus  int
		wantCode    string
		wantPointer string
		wantField   string
	}{
		{"invalid json", `{"display_name":`, 400, "malformed_request", "", ""},
		{"number", `{"display_name": 5}`, 400, "malformed_request", "", ""},
		{"empty body", ``, 400, "malformed_request", "", ""},
		{"no fields", `{}`, 422, "validation_failed", "", "no_fields"},
		{"null", `{"display_name": null}`, 422, "validation_failed", "/display_name", "not_allowed"},
		{"too short", `{"display_name": "ab"}`, 422, "validation_failed", "/display_name", "too_short"},
		{"too short after trimming", `{"display_name": "   ab     "}`, 422, "validation_failed", "/display_name", "too_short"},
		{"too long", `{"display_name": "` + strings.Repeat("é", 81) + `"}`, 422, "validation_failed", "/display_name", "too_long"},
		{"control character", `{"display_name": "bad\u0000name"}`, 422, "validation_failed", "/display_name", "invalid_format"},
		{"unknown field", `{"email": "x@example.com"}`, 422, "validation_failed", "/email", "unknown_field"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			before := decodeUser(t, e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}))

			rec := e.patchMe(bearer(s), nil, tt.body)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.wantStatus, rec.Body)
			}
			var p httpx.Problem
			if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
			if p.Code != tt.wantCode {
				t.Fatalf("code = %q, want %q", p.Code, tt.wantCode)
			}
			if tt.wantField != "" {
				if len(p.Errors) != 1 || p.Errors[0].Pointer != tt.wantPointer || p.Errors[0].Code != tt.wantField {
					t.Fatalf("errors = %+v", p.Errors)
				}
			}
			after := decodeUser(t, e.do(req{method: http.MethodGet, path: "/api/v1/me", cookies: []*http.Cookie{s.access}}))
			if after.DisplayName != before.DisplayName {
				t.Fatalf("display_name changed to %q", after.DisplayName)
			}
		})
	}
}

func TestUpdateMeAuth(t *testing.T) {
	body := `{"display_name": "Ada Lovelace"}`
	tests := []struct {
		name       string
		prepare    func(e *testEnv, s session) req
		wantStatus int
		wantCode   string
	}{
		{"no token", func(e *testEnv, s session) req {
			return req{method: http.MethodPatch, path: "/api/v1/me", body: body}
		}, 401, "unauthenticated"},
		{"expired", func(e *testEnv, s session) req {
			e.clock.advance(AccessTokenTTL + time.Second)
			return req{method: http.MethodPatch, path: "/api/v1/me", header: bearer(s), body: body}
		}, 401, "token_expired"},
		{"disabled account", func(e *testEnv, s session) req {
			for id := range e.store.users {
				e.store.setStatus(id, "disabled")
			}
			return req{method: http.MethodPatch, path: "/api/v1/me", header: bearer(s), body: body}
		}, 401, "account_disabled"},
		{"cookie without origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPatch, path: "/api/v1/me", cookies: []*http.Cookie{s.access}, body: body}
		}, 403, "origin_mismatch"},
		{"cookie from another origin", func(e *testEnv, s session) req {
			return req{method: http.MethodPatch, path: "/api/v1/me", cookies: []*http.Cookie{s.access}, header: map[string]string{"Origin": "https://evil.test"}, body: body}
		}, 403, "origin_mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestEnv(t)
			s := e.signIn()
			rec := e.do(tt.prepare(e, s))
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.wantStatus, rec.Body)
			}
			if code := problemCode(t, rec); code != tt.wantCode {
				t.Fatalf("code = %q, want %q", code, tt.wantCode)
			}
		})
	}
}

func TestUpdateMeWhenTheUserIsGone(t *testing.T) {
	e := newTestEnv(t)
	s := e.signIn()
	e.store.updateErr = pgx.ErrNoRows

	rec := e.patchMe(bearer(s), nil, `{"display_name": "Ada Lovelace"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if code := problemCode(t, rec); code != "unauthenticated" {
		t.Fatalf("code = %q, want unauthenticated", code)
	}
}

func TestUpdateMeStoreFailure(t *testing.T) {
	e := newTestEnv(t)
	s := e.signIn()
	e.store.updateErr = errors.New("boom")

	rec := e.patchMe(bearer(s), nil, `{"display_name": "Ada Lovelace"}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if code := problemCode(t, rec); code != "internal_error" {
		t.Fatalf("code = %q, want internal_error", code)
	}

	e.store.updateErr = context.DeadlineExceeded
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	hr := httptest.NewRequest(http.MethodPatch, "https://api.test/api/v1/me", strings.NewReader(`{"display_name": "Ada Lovelace"}`)).WithContext(ctx)
	hr.Header.Set("Authorization", "Bearer "+s.access.Value)
	rec = httptest.NewRecorder()
	e.router.ServeHTTP(rec, hr)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if code := problemCode(t, rec); code != "timeout" {
		t.Fatalf("code = %q, want timeout", code)
	}
}
