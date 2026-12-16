package queuecmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const (
	IdempotencyHeader = "Idempotency-Key"
	maxBodyBytes      = 1 << 20
)

func ReadIdempotency(w http.ResponseWriter, r *http.Request) (Idempotency, bool) {
	key, err := uuid.Parse(r.Header.Get(IdempotencyHeader))
	if err != nil {
		_ = httpx.WriteProblemDetails(w, r, httpx.Problem{
			Status: http.StatusBadRequest,
			Code:   "idempotency_key_required",
			Title:  "Idempotency-Key header must be a UUID",
		})
		return Idempotency{}, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		_ = httpx.WriteProblemDetails(w, r, httpx.Problem{
			Status: http.StatusBadRequest,
			Code:   "malformed_request",
			Title:  "Malformed request body",
			Detail: "the body could not be read or is larger than 1 MiB",
		})
		return Idempotency{}, false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	sum := sha256.New()
	sum.Write([]byte(r.Method + " " + r.URL.Path + "\n"))
	sum.Write(body)
	return Idempotency{Key: key, RequestHash: sum.Sum(nil)}, true
}

func WriteResponse(w http.ResponseWriter, resp Response) {
	if resp.Body == nil {
		w.WriteHeader(resp.Status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

func WriteError(w http.ResponseWriter, r *http.Request, logger *zap.SugaredLogger, err error) {
	var ce *Error
	if errors.As(err, &ce) {
		if ce.Code == ErrQueueBusy.Code {
			w.Header().Set("Retry-After", "1")
		}
		_ = httpx.WriteProblemDetails(w, r, httpx.Problem{
			Status:             ce.Status,
			Code:               ce.Code,
			Title:              ce.Title,
			Detail:             ce.Detail,
			Errors:             ce.Fields,
			RequiredPermission: ce.RequiredPermission,
			CurrentState:       ce.CurrentState,
			TicketRef:          ce.TicketRef,
		})
		return
	}
	logger.Errorw("request failed", "error", err, "method", r.Method, "route", routePattern(r), "request_id", middleware.GetReqID(r.Context()))
	if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		_ = httpx.WriteTimeout(w, r)
		return
	}
	_ = httpx.WriteProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal server error")
}

func Respond(w http.ResponseWriter, r *http.Request, logger *zap.SugaredLogger, resp Response, err error) {
	if err != nil {
		WriteError(w, r, logger, err)
		return
	}
	WriteResponse(w, resp)
}

func routePattern(r *http.Request) string {
	if rc := chi.RouteContext(r.Context()); rc != nil {
		return rc.RoutePattern()
	}
	return ""
}
