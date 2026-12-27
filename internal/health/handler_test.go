package health

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

type fakePinger struct{ err error }

func (f fakePinger) Ping(context.Context) error { return f.err }

type silentPinger struct{}

func (silentPinger) Ping(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func serve(t *testing.T, h *Handler, path string) (int, readyResponse) {
	t.Helper()
	r := chi.NewRouter()
	h.Routes(r)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))

	var body readyResponse
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return rec.Code, body
}

func TestHealth(t *testing.T) {
	code, body := serve(t, NewHandler(fakePinger{errors.New("down")}, nil, zap.NewNop().Sugar()), "/health")
	if code != http.StatusOK || body.Status != "ok" {
		t.Fatalf("status = %d, body = %+v", code, body)
	}
}

func TestReady(t *testing.T) {
	down := errors.New("connection refused")

	tests := []struct {
		name       string
		postgres   Pinger
		redis      Pinger
		wantStatus int
		wantChecks map[string]string
	}{
		{"redis disabled", fakePinger{}, nil, http.StatusOK, map[string]string{"postgres": "ok"}},
		{"all up", fakePinger{}, fakePinger{}, http.StatusOK, map[string]string{"postgres": "ok", "redis": "ok"}},
		{"postgres down", fakePinger{down}, fakePinger{}, http.StatusServiceUnavailable, map[string]string{"postgres": "unavailable", "redis": "ok"}},
		{"redis down", fakePinger{}, fakePinger{down}, http.StatusOK, map[string]string{"postgres": "ok", "redis": "degraded"}},
		{"both down", fakePinger{down}, fakePinger{down}, http.StatusServiceUnavailable, map[string]string{"postgres": "unavailable", "redis": "degraded"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, body := serve(t, NewHandler(tt.postgres, tt.redis, zap.NewNop().Sugar()), "/ready")
			if code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", code, tt.wantStatus)
			}
			wantText := "ok"
			if tt.wantStatus != http.StatusOK {
				wantText = "unavailable"
			}
			if body.Status != wantText {
				t.Fatalf("body status = %q, want %q", body.Status, wantText)
			}
			if len(body.Checks) != len(tt.wantChecks) {
				t.Fatalf("checks = %v, want %v", body.Checks, tt.wantChecks)
			}
			for k, v := range tt.wantChecks {
				if body.Checks[k] != v {
					t.Fatalf("checks = %v, want %v", body.Checks, tt.wantChecks)
				}
			}
		})
	}
}

func TestReadyWaitsForEachDependencyAsLongAsItMay(t *testing.T) {
	tests := []struct {
		name       string
		postgres   Pinger
		redis      Pinger
		wantStatus int
		wantChecks map[string]string
		wantTook   time.Duration
	}{
		{"redis never answers", fakePinger{}, silentPinger{}, http.StatusOK, map[string]string{"postgres": "ok", "redis": "degraded"}, 500 * time.Millisecond},
		{"postgres never answers", silentPinger{}, fakePinger{}, http.StatusServiceUnavailable, map[string]string{"postgres": "unavailable", "redis": "ok"}, 2 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				code, body := serve(t, NewHandler(tt.postgres, tt.redis, zap.NewNop().Sugar()), "/ready")
				if took := time.Since(start); took != tt.wantTook {
					t.Errorf("answered after %v, want %v", took, tt.wantTook)
				}
				if code != tt.wantStatus || !maps.Equal(body.Checks, tt.wantChecks) {
					t.Errorf("status = %d, checks = %v; want %d, %v", code, body.Checks, tt.wantStatus, tt.wantChecks)
				}
			})
		})
	}
}
