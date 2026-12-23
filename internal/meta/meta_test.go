package meta

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

type fakeLimits struct {
	hosts, tickets int32
	err            error
}

func (f fakeLimits) GetInstanceLimits(context.Context) (repo.GetInstanceLimitsRow, error) {
	return repo.GetInstanceLimitsRow{QueuesPerHost: f.hosts, ActiveTicketsPerQueue: f.tickets}, f.err
}

func TestMetaErrorIsNotCacheable(t *testing.T) {
	r := chi.NewRouter()
	NewHandler("1.2.3", "", fakeLimits{err: errors.New("down")}, zap.NewNop().Sugar()).Routes(r)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/meta", nil))
	if rec.Code != http.StatusInternalServerError || rec.Header().Get("Cache-Control") != "" {
		t.Fatalf("status = %d, Cache-Control %q", rec.Code, rec.Header().Get("Cache-Control"))
	}
}

func TestMeta(t *testing.T) {
	r := chi.NewRouter()
	NewHandler("1.2.3", "", fakeLimits{hosts: 12, tickets: 700}, zap.NewNop().Sugar()).Routes(r)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/meta", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "public, max-age=300" {
		t.Errorf("Cache-Control = %q", got)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q", got)
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"api_version":         `"1.2.3"`,
		"web_push_public_key": `null`,
		"channels":            `[]`,
		"limits":              `{"queues_per_host":12,"members_per_queue":20,"pending_invitations_per_queue":20,"active_tickets_per_queue":700,"retention_days":null}`,
	}
	if len(body) != len(want) {
		t.Errorf("fields = %d, want %d: %s", len(body), len(want), rec.Body)
	}
	for k, v := range want {
		if got, ok := body[k]; !ok || string(got) != v {
			t.Errorf("%s = %s, want %s", k, got, v)
		}
	}
}

func TestMetaWithWebPush(t *testing.T) {
	r := chi.NewRouter()
	NewHandler("1.2.3", "BPublicKey_x", fakeLimits{hosts: 1, tickets: 1}, zap.NewNop().Sugar()).Routes(r)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/meta", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if got := string(body["web_push_public_key"]); got != `"BPublicKey_x"` {
		t.Errorf("web_push_public_key = %s", got)
	}
	if got := string(body["channels"]); got != `["web_push"]` {
		t.Errorf("channels = %s", got)
	}
}
