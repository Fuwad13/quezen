package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const goodToken = "good-token"

type fakeAuthenticator struct {
	user auth.AuthenticatedUser
}

func (f fakeAuthenticator) AuthenticateToken(_ context.Context, token string) (auth.AuthenticatedUser, error) {
	switch token {
	case goodToken:
		return f.user, nil
	case "db-down":
		return auth.AuthenticatedUser{}, errors.New("connection refused")
	default:
		return auth.AuthenticatedUser{}, auth.ErrInvalidToken
	}
}

func TestJWTAuthMiddleware(t *testing.T) {
	user := auth.AuthenticatedUser{ID: uuid.Must(uuid.NewV7()), DisplayName: "Jane"}

	tests := []struct {
		name       string
		header     string
		wantStatus int
	}{
		{"missing header", "", http.StatusUnauthorized},
		{"bad scheme", "Basic " + goodToken, http.StatusUnauthorized},
		{"no token", "Bearer", http.StatusUnauthorized},
		{"extra parts", "Bearer " + goodToken + " extra", http.StatusUnauthorized},
		{"invalid token", "Bearer bad-token", http.StatusUnauthorized},
		{"lookup failure", "Bearer db-down", http.StatusInternalServerError},
		{"valid token", "Bearer " + goodToken, http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotUser auth.AuthenticatedUser
			var gotOK bool
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotUser, gotOK = UserFromContext(r.Context())
			})

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tt.header != "" {
				req.Header.Set("Authorization", tt.header)
			}
			rec := httptest.NewRecorder()
			JWTAuthMiddleware(fakeAuthenticator{user: user}, zap.NewNop().Sugar())(next).ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK {
				if !gotOK || gotUser != user {
					t.Fatalf("user in context = %+v (ok=%v), want %+v", gotUser, gotOK, user)
				}
			} else if gotOK {
				t.Fatal("next handler ran for a rejected request")
			}
		})
	}
}

func TestOptionalJWTAuthMiddlewareWithoutHeader(t *testing.T) {
	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if _, ok := UserFromContext(r.Context()); ok {
			t.Error("unexpected user in context")
		}
	})

	rec := httptest.NewRecorder()
	OptionalJWTAuthMiddleware(fakeAuthenticator{}, zap.NewNop().Sugar())(next).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !called || rec.Code != http.StatusOK {
		t.Fatalf("called=%v status=%d", called, rec.Code)
	}
}

func TestRateLimiterMiddlewareRetryAfter(t *testing.T) {
	rl := ratelimiter.NewFixedWindowRateLimiter(1, time.Minute)
	h := RateLimiterMiddleware(rl)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	secs, err := strconv.Atoi(rec.Header().Get("Retry-After"))
	if err != nil || secs < 1 || secs > 60 {
		t.Fatalf("Retry-After = %q, want whole seconds in [1, 60]", rec.Header().Get("Retry-After"))
	}
}

func TestRequestLoggerAllowsClearingWriteDeadline(t *testing.T) {
	errc := make(chan error, 1)
	h := RequestLogger(zap.NewNop().Sugar())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		errc <- http.NewResponseController(w).SetWriteDeadline(time.Time{})
	}))

	srv := httptest.NewServer(h)
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if err := <-errc; err != nil {
		t.Fatalf("SetWriteDeadline() error = %v", err)
	}
}
