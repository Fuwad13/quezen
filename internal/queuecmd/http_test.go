package queuecmd

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestQueueBusyCopySendsRetryAfter(t *testing.T) {
	busy := *ErrQueueBusy
	busy.Detail = "another command holds the queue"
	rec := httptest.NewRecorder()
	WriteError(rec, httptest.NewRequest(http.MethodPost, "/", nil), zap.NewNop().Sugar(), &busy)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("status %d retry-after %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

func TestUnknownErrorLogsRoutePattern(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	logger := zap.New(core).Sugar()
	r := chi.NewRouter()
	r.Post("/queues/{queueId}/pause", func(w http.ResponseWriter, r *http.Request) {
		WriteError(w, r, logger, errors.New("boom"))
	})
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/queues/42/pause", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d", rec.Code)
	}
	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("log entries = %d", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields["route"] != "/queues/{queueId}/pause" || fields["method"] != http.MethodPost {
		t.Errorf("fields %v", fields)
	}
}

func TestInsertEventNeedsActor(t *testing.T) {
	err := InsertEvent(context.Background(), nil, 1, 2, Event{Type: "ticket_called"})
	if err == nil {
		t.Fatal("event without an actor was accepted")
	}
}
