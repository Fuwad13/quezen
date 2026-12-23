package admin

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const maxBodyBytes = 1 << 20

type Handler struct {
	svc         *Service
	requireUser func(http.Handler) http.Handler
	logger      *zap.SugaredLogger
}

func NewHandler(svc *Service, requireUser func(http.Handler) http.Handler, logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, requireUser: requireUser, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Route("/admin", func(r chi.Router) {
		r.Use(h.requireUser, h.requireAdmin)
		r.Get("/users", h.listUsers)
		r.Get("/users/{userId}", h.getUser)
		r.Post("/users/{userId}/disable", h.disableUser)
		r.Post("/users/{userId}/enable", h.enableUser)
		r.Post("/queues/{queueId}/close", h.closeQueue)
		r.Get("/limits", h.getLimits)
		r.Patch("/limits", h.updateLimits)
	})
}

func (h *Handler) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok, err := h.svc.Allowed(r.Context(), userID(r))
		if err == nil && !ok {
			err = queuecmd.Forbidden(access.InstanceManage)
		}
		if err != nil {
			queuecmd.WriteError(w, r, h.logger, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// @Summary		List accounts
// @Description	Every account, newest first. `email` keeps accounts whose email contains the text, in any case, and `status` keeps only `active` or `disabled` ones. Page with `limit` and the `next_cursor` from the previous page, sending the same filters; `next_cursor` is null on the last page.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			email	query		string	false	"Part of the email"					maxLength(320)
// @Param			status	query		string	false	"Only accounts with this status"	Enums(active, disabled)
// @Param			limit	query		int		false	"Page size"							minimum(1)	maximum(200)	default(50)
// @Param			cursor	query		string	false	"next_cursor from the previous page"
// @Success		200		{object}	userPage
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/users [get]
func (h *Handler) listUsers(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	f := userFilter{cursor: query.Get("cursor"), email: query.Get("email"), status: query.Get("status")}
	if raw := query.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			queuecmd.WriteError(w, r, h.logger, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "invalid_format", Message: "must be a whole number"}))
			return
		}
		if n == 0 {
			n = -1
		}
		f.limit = n
	}
	page, err := h.svc.ListUsers(r.Context(), f)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, page)
}

// @Summary		Get an account
// @Description	One account with its status, platform roles and the queues it hosts (deleted queues left out), newest first. `disabled` is there only while the account is disabled: when, by which admin (`by` is null when that account is gone) and the `reason`, null when none was given.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. An unknown user answers 404 `not_found`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			userId	path		string	true	"User id"	format(uuid)
// @Success		200		{object}	userDetail
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/users/{userId} [get]
func (h *Handler) getUser(w http.ResponseWriter, r *http.Request) {
	id, ok := h.targetUser(w, r)
	if !ok {
		return
	}
	out, err := h.svc.GetUser(r.Context(), id)
	h.respondUser(w, r, out, err)
}

// @Summary		Disable an account
// @Description	Blocks the account and revokes all its sessions. Its requests, token refreshes and sign-ins then answer `account_disabled`, and its open live streams end within about 15 seconds with `session_ended`. Its queues are left as they are; close them with POST /admin/queues/{queueId}/close.
// @Description	The body is optional; `reason` (up to 500 characters) is kept with the action and shown as `disabled.reason`. Safe to repeat: disabling a disabled account answers 200 and keeps the first reason. No `Idempotency-Key` is needed. Admins cannot disable themselves: 409 `cannot_disable_self`.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Tags			admin
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			userId	path		string			true	"User id"	format(uuid)
// @Param			body	body		disableRequest	false	"Why, optional"
// @Success		200		{object}	userDetail
// @Failure		400		{object}	httpx.Problem	"malformed_request"
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		409		{object}	httpx.Problem	"cannot_disable_self"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/users/{userId}/disable [post]
func (h *Handler) disableUser(w http.ResponseWriter, r *http.Request) {
	id, ok := h.targetUser(w, r)
	if !ok {
		return
	}
	var req disableRequest
	if !readOptionalBody(w, r, &req) {
		return
	}
	out, err := h.svc.DisableUser(r.Context(), userID(r), id, req)
	h.respondUser(w, r, out, err)
}

// @Summary		Enable an account
// @Description	Lets a disabled account sign in again. Its old sessions stay revoked. Safe to repeat: enabling an active account answers 200 and changes nothing. Takes no body and no `Idempotency-Key`.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			userId	path		string	true	"User id"	format(uuid)
// @Success		200		{object}	userDetail
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/users/{userId}/enable [post]
func (h *Handler) enableUser(w http.ResponseWriter, r *http.Request) {
	id, ok := h.targetUser(w, r)
	if !ok {
		return
	}
	out, err := h.svc.EnableUser(r.Context(), userID(r), id)
	h.respondUser(w, r, out, err)
}

// @Summary		Close any queue
// @Description	Closes an open or paused queue, whoever hosts it, and ends every active ticket as cancelled. Raises the queue's version by one and writes a `queue_closed` event, so open screens update and joiners are notified as on a normal close. The host or a manager can reopen it. A closed queue answers 409 `invalid_transition` with `current_state`; an unknown or deleted one 404 `not_found`. Takes no body.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	queueSummary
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
// @Router			/admin/queues/{queueId}/close [post]
func (h *Handler) closeQueue(w http.ResponseWriter, r *http.Request) {
	queueID, err := strconv.ParseInt(chi.URLParam(r, "queueId"), 10, 64)
	if err != nil || queueID < 1 {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.CloseQueue(r.Context(), userID(r), idem, queueID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Get the instance limits
// @Description	The limits an admin can change: `queues_per_host` (queues one account can host) and `active_tickets_per_queue` (people waiting, called or being served in one queue). `updated_by` is the admin who last changed them, null when nobody has or that account is gone. This answer is always current; GET /meta shows the same numbers to everyone but may be cached for 5 minutes.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Success		200	{object}	limits
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403	{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/admin/limits [get]
func (h *Handler) getLimits(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.Limits(r.Context())
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

// @Summary		Change the instance limits
// @Description	JSON merge patch: send one or both fields, else 422 `{"pointer": "", "code": "no_fields"}`. Each is a whole number of at least 1 and cannot be null. The change applies at once to new queues, joins and walk-ins. Lowering a limit removes nothing: hosts keep their queues, tickets stay in line, and a queue keeps a `cap` above the new limit, though the limit still applies. Answers with the limits after the change; sending the current values changes nothing. Safe to repeat, so no `Idempotency-Key` is needed.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Tags			admin
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			body	body		updateLimitsRequest	true	"Limits to change"
// @Success		200		{object}	limits
// @Failure		400		{object}	httpx.Problem	"malformed_request"
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/limits [patch]
func (h *Handler) updateLimits(w http.ResponseWriter, r *http.Request) {
	var req updateLimitsRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	out, err := h.svc.UpdateLimits(r.Context(), userID(r), req)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

func (h *Handler) respondUser(w http.ResponseWriter, r *http.Request, out userDetail, err error) {
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

func (h *Handler) targetUser(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "userId"))
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, errUserNotFound)
		return uuid.Nil, false
	}
	return id, true
}

func readOptionalBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		detail := "the body could not be read"
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			detail = "request body must not exceed 1MB"
		}
		_ = httpx.WriteProblemDetails(w, r, httpx.Problem{
			Status: http.StatusBadRequest,
			Code:   "malformed_request",
			Title:  "Malformed request body",
			Detail: detail,
		})
		return false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return httpx.ReadBody(w, r, dst)
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
