package member

import (
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"
	"go.uber.org/zap"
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
	r.Group(func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/queues/{queueId}/members", h.list)
		r.Patch("/queues/{queueId}/members/{userId}", h.update)
		r.Delete("/queues/{queueId}/members/{userId}", h.remove)
	})
}

// @Summary		List a queue's members
// @Description	Everyone who works on the queue, with their role and the counter they are on (`counter_id`, null when on none): the host first, then the others in the order they were added. `is_me` marks the caller. A queue has at most 20 members, so the list has no paging. Needs `queue.view` (every member).
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			members
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	memberList
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/members [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	list, err := h.svc.List(r.Context(), userID(r), queueID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, list)
}

// @Summary		Change a member's role or counter
// @Description	JSON merge patch with `role`, `counter_id` or both; at least one, else 422 `{"pointer": "", "code": "no_fields"}`. `role` switches a member between `manager` and `staff` and needs `queue.manage_members` (host only); the host's role cannot change: 409 `host_role_locked`. `counter_id` puts the member on that counter, moving them off any other, and `null` takes them off their counter; it needs `counter.manage` (host or manager), and works for the host too. The last member on a counter with a `called` or `serving` ticket cannot be moved or taken off it: 409 `counter_busy` and nothing changes, the role included, until those people are served, skipped, removed or moved back, or another member joins.
// @Description	A change raises the queue's version by one and writes one event: `member_role_changed` when the role changes (with the counter change in its payload), else `counter_member_assigned`. Sending values the member already has answers 200 and changes nothing. Answers with the member after the change.
// @Description	A `userId` that is not a member of the queue answers 404 `not_found`. Field errors: a `role` other than `manager` or `staff`, or `null`, gives `{"pointer": "/role", "code": "not_allowed"}`; a `counter_id` that is not an active counter of the queue gives `{"pointer": "/counter_id", "code": "not_allowed"}`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			members
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			userId			path		string				true	"The member's user id"						format(uuid)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		updateMemberRequest	true	"Fields to change"
// @Success		200				{object}	memberResponse
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"host_role_locked, counter_busy"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/members/{userId} [patch]
func (h *Handler) update(w http.ResponseWriter, r *http.Request) {
	queueID, target, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req updateMemberRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.Update(r.Context(), userID(r), idem, queueID, target, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Remove a member or leave a queue
// @Description	Removes a manager or staff member from the queue. Removing someone else needs `queue.manage_members` (host only); any manager or staff member may remove themselves to leave the queue. The host cannot be removed or leave: 409 `host_role_locked`; the host deletes the queue instead. The last member on a counter with a `called` or `serving` ticket cannot be removed or leave: 409 `counter_busy`, until those people are served, skipped, removed or moved back, or another member joins that counter. Raises the queue's version by one and writes a `member_removed` event. The removed user gets 404 on their next request for the queue.
// @Description	A `userId` that is not a member of the queue answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on the role change; a retry after leaving still replays 204.
// @Tags			members
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path	int		true	"Queue id"									minimum(1)
// @Param			userId			path	string	true	"The member's user id"						format(uuid)
// @Param			Idempotency-Key	header	string	true	"UUID made by the client for this action"	format(uuid)
// @Success		204				"Removed"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"host_role_locked, counter_busy"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/members/{userId} [delete]
func (h *Handler) remove(w http.ResponseWriter, r *http.Request) {
	queueID, target, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Remove(r.Context(), userID(r), idem, queueID, target)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func (h *Handler) ids(w http.ResponseWriter, r *http.Request) (int64, uuid.UUID, bool) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return 0, uuid.Nil, false
	}
	target, err := uuid.Parse(chi.URLParam(r, "userId"))
	if err != nil {
		h.writeError(w, r, errMemberNotFound)
		return 0, uuid.Nil, false
	}
	return queueID, target, true
}

func (h *Handler) queueID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, "queueId"), 10, 64)
	if err != nil || id < 1 {
		h.writeError(w, r, queuecmd.ErrNotFound)
		return 0, false
	}
	return id, true
}

func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	queuecmd.WriteError(w, r, h.logger, err)
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
