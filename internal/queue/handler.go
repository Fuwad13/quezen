package queue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const (
	idempotencyHeader = "Idempotency-Key"
	maxBodyBytes      = 1 << 20
	queuesPath        = "/api/v1/queues/"
)

type Handler struct {
	svc         *Service
	requireUser func(http.Handler) http.Handler
	validate    *validator.Validate
	logger      *zap.SugaredLogger
}

func NewHandler(svc *Service, requireUser func(http.Handler) http.Handler, validate *validator.Validate, logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, requireUser: requireUser, validate: validate, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Route("/queues", func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/", h.list)
		r.Post("/", h.create)
		r.Route("/{queueId}", func(r chi.Router) {
			r.Get("/", h.get)
			r.Patch("/", h.update)
			r.Delete("/", h.delete)
			r.Post("/pause", h.pause)
			r.Post("/resume", h.resume)
			r.Post("/close", h.close)
			r.Post("/reopen", h.reopen)
		})
	})
}

// @Summary		List my queues
// @Description	The queues the caller is a member of (host, manager or staff), newest first, with the caller's role, the state, the number of active tickets and the version. Deleted queues are left out.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token. Page with `limit` and the `next_cursor` from the previous page; `next_cursor` is null on the last page.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			limit	query		int		false	"Page size"	minimum(1)	maximum(200)	default(50)
// @Param			cursor	query		string	false	"next_cursor from the previous page"
// @Success		200		{object}	queueSummaryPage
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		422		{object}	httpx.Problem	"validation_failed: limit out of range or cursor not from this list"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	limit := 0
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			h.writeError(w, r, validationFailed(httpx.FieldError{Pointer: "/limit", Code: "invalid_format", Message: "must be a whole number"}))
			return
		}
		if n == 0 {
			n = -1
		}
		limit = n
	}
	page, err := h.svc.List(r.Context(), userID(r), limit, r.URL.Query().Get("cursor"))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, page)
}

// @Summary		Create a queue
// @Description	Creates a queue and makes the caller its host, in one transaction. The server picks the 12-character `slug` used in the join link. A user can host at most 10 queues that are not deleted; one more answers 409 `host_queue_limit`.
// @Description	Omitted fields take their defaults: no description, no cap, `near_front_threshold` 3, `default_service_min` 5, `time_zone` UTC and `show_full_phone` false. `cap` is at most 500. `time_zone` must be an IANA zone name such as `Asia/Dhaka`; the web app should send the browser's zone. An unknown zone answers 422 with the field error `{"pointer": "/time_zone", "code": "invalid_format"}`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			queues
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		createQueueRequest	true	"The new queue"
// @Success		201				{object}	queueResponse
// @Header			201				{string}	Location		"/api/v1/queues/{queueId}"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		409				{object}	httpx.Problem	"host_queue_limit"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues [post]
func (h *Handler) create(w http.ResponseWriter, r *http.Request) {
	idem, ok := h.readIdempotency(w, r)
	if !ok {
		return
	}
	var req createQueueRequest
	if !httpx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}
	resp, err := h.svc.Create(r.Context(), userID(r), idem, req)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	var created struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(resp.Body, &created) == nil && created.ID > 0 {
		w.Header().Set("Location", queuesPath+strconv.FormatInt(created.ID, 10))
	}
	writeResponse(w, resp)
}

// @Summary		Get a queue
// @Description	The queue's settings, its `join_url`, and `my_access`: the caller's role and permissions, so the app can hide controls the caller cannot use. The server still checks every request. Needs `queue.view` (every member).
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	queueResponse
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId} [get]
func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	view, err := h.svc.Get(r.Context(), userID(r), queueID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

// @Summary		Edit queue settings
// @Description	JSON merge patch: send only the fields to change, at least one. `null` clears `description` or `cap`; the other fields cannot be null. Ticket order never changes, and lowering `cap` below the active count keeps every ticket. The last write wins. Answers with the updated queue. Needs `queue.update` (host or manager).
// @Description	Field errors in the 422 `validation_failed` answer: an empty body gives `{"pointer": "", "code": "no_fields"}`, which belongs to the whole form; `null` for a field that cannot be cleared gives `not_allowed`; an unknown `time_zone` (it must be an IANA zone name such as `Asia/Dhaka`) gives `invalid_format`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		updateQueueRequest	true	"Fields to change"
// @Success		200				{object}	queueResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId} [patch]
func (h *Handler) update(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := h.readIdempotency(w, r)
	if !ok {
		return
	}
	var req updateQueueRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	h.respond(w, r)(h.svc.Update(r.Context(), userID(r), idem, queueID, req))
}

// @Summary		Pause a queue
// @Description	Open to paused. A paused queue refuses joins and keeps every ticket. Any other state answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	queueResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/pause [post]
func (h *Handler) pause(w http.ResponseWriter, r *http.Request) {
	h.simpleCommand(w, r, h.svc.Pause)
}

// @Summary		Resume a queue
// @Description	Paused to open. Any other state answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	queueResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/resume [post]
func (h *Handler) resume(w http.ResponseWriter, r *http.Request) {
	h.simpleCommand(w, r, h.svc.Resume)
}

// @Summary		Close a queue
// @Description	Open or paused to closed. `keep_serving` keeps the active tickets so the team can finish the line; `cancel_all` ends every active ticket as cancelled. A closed queue refuses joins. A closed queue answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		closeQueueRequest	true	"What happens to active tickets"
// @Success		200				{object}	queueResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/close [post]
func (h *Handler) close(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := h.readIdempotency(w, r)
	if !ok {
		return
	}
	var req closeQueueRequest
	if !httpx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}
	h.respond(w, r)(h.svc.Close(r.Context(), userID(r), idem, queueID, req.ActiveTickets))
}

// @Summary		Reopen a queue
// @Description	Closed to open. Ticket numbering carries on from where it stopped. Any other state answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	queueResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/reopen [post]
func (h *Handler) reopen(w http.ResponseWriter, r *http.Request) {
	h.simpleCommand(w, r, h.svc.Reopen)
}

// @Summary		Delete a queue
// @Description	Closes the queue, ends its active tickets as cancelled and removes it from every member's list at once. Needs `queue.delete` (host only).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path	int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header	string	true	"UUID made by the client for this action"	format(uuid)
// @Success		204				"Deleted"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId} [delete]
func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	h.simpleCommand(w, r, h.svc.Delete)
}

type simpleCommandFunc func(ctx context.Context, userID uuid.UUID, idem Idempotency, queueID int64) (Response, error)

func (h *Handler) simpleCommand(w http.ResponseWriter, r *http.Request, fn simpleCommandFunc) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := h.readIdempotency(w, r)
	if !ok {
		return
	}
	h.respond(w, r)(fn(r.Context(), userID(r), idem, queueID))
}

func (h *Handler) respond(w http.ResponseWriter, r *http.Request) func(Response, error) {
	return func(resp Response, err error) {
		if err != nil {
			h.writeError(w, r, err)
			return
		}
		writeResponse(w, resp)
	}
}

func writeResponse(w http.ResponseWriter, resp Response) {
	if resp.Body == nil {
		w.WriteHeader(resp.Status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

func (h *Handler) readIdempotency(w http.ResponseWriter, r *http.Request) (Idempotency, bool) {
	key, err := uuid.Parse(r.Header.Get(idempotencyHeader))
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

func (h *Handler) queueID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, "queueId"), 10, 64)
	if err != nil || id < 1 {
		h.writeError(w, r, errNotFound)
		return 0, false
	}
	return id, true
}

func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var qe *Error
	if errors.As(err, &qe) {
		if qe == errQueueBusy {
			w.Header().Set("Retry-After", "1")
		}
		_ = httpx.WriteProblemDetails(w, r, httpx.Problem{
			Status:             qe.Status,
			Code:               qe.Code,
			Title:              qe.Title,
			Detail:             qe.Detail,
			Errors:             qe.Fields,
			RequiredPermission: qe.RequiredPermission,
			CurrentState:       qe.CurrentState,
		})
		return
	}
	h.logger.Errorw("queue request failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
	if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		_ = httpx.WriteTimeout(w, r)
		return
	}
	_ = httpx.WriteProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal server error")
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
