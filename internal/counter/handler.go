package counter

import (
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	svc         *Service
	requireUser func(http.Handler) http.Handler
	logger      *zap.SugaredLogger
}

func NewHandler(svc *Service, requireUser func(http.Handler) http.Handler, logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, requireUser: requireUser, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Group(func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/queues/{queueId}/counters", h.list)
		r.Post("/queues/{queueId}/counters", h.add)
		r.Post("/queues/{queueId}/counters/leave", h.leave)
		r.Patch("/queues/{queueId}/counters/{counterId}", h.rename)
		r.Delete("/queues/{queueId}/counters/{counterId}", h.delete)
		r.Post("/queues/{queueId}/counters/{counterId}/join", h.join)
		r.Post("/queues/{queueId}/counters/{counterId}/open", h.open)
		r.Post("/queues/{queueId}/counters/{counterId}/close", h.close)
	})
}

// @Summary		List a queue's counters
// @Description	Every counter of the queue in position order (1 to 5), with its name, whether it is `open` or `closed`, the members on it, the tickets called to it (oldest call first) and the ticket in service at it, or null. Ticket names and phones are in the dashboard's `tickets`; match them by `id`. `version` is the queue version the list was read at. Needs `queue.view` (every member), so this route never answers 403.
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	list
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/counters [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	out, err := h.svc.List(r.Context(), userID(r), queueID)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

// @Summary		Add a counter
// @Description	Adds one open counter in the last position. `name` is optional, trimmed, 1 to 24 characters; without it, or with no body, the counter is called "Counter N", where N is its position or the next number whose name no counter of the queue uses. A queue has at most 5 counters: 409 `counter_limit`. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change; the new one is last. Needs `counter.manage` (host or manager).
// @Description	Raises the queue's version by one and writes a `counters_changed` event with `{from, to, added: {id, name}}`, where `from` and `to` are the number of counters. Field errors: `/name` gives `required` or `too_long`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int			true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string		true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		addRequest	false	"The counter's name"
// @Success		200				{object}	list
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"counter_limit"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/counters [post]
func (h *Handler) add(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req addRequest
	if !httpx.ReadOptionalBody(w, r, &req) {
		return
	}
	resp, err := h.svc.Add(r.Context(), userID(r), idem, queueID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Delete a counter
// @Description	Deletes that counter. Counters after it move up one position, so positions stay 1 to n; they keep their id, name, state, members and tickets. Members on the deleted counter are left on no counter. History keeps its name on past tickets. Answers with the remaining counters as GET /queues/{queueId}/counters does, at the version after the change. Needs `counter.manage` (host or manager). Send no body.
// @Description	The queue's only counter answers 409 `last_counter`. A counter with a `called` or `serving` ticket answers 409 `counter_busy`, until those people are served, skipped, removed or moved back. A `counterId` that is not an active counter of the queue, also one already deleted, answers 404 `not_found`.
// @Description	Raises the queue's version by one and writes a `counters_changed` event with `{from, to, removed: {id, name}}`, where `from` and `to` are the number of counters.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			counterId		path		int		true	"Counter id"								minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	list
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"last_counter, counter_busy"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/counters/{counterId} [delete]
func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	queueID, counterID, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Delete(r.Context(), userID(r), idem, queueID, counterID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Rename a counter
// @Description	Sets the counter's name, trimmed, 1 to 24 characters. Raises the queue's version by one and writes a `counters_changed` event; sending the current name changes nothing. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change. Needs `counter.manage` (host or manager).
// @Description	A `counterId` that is not an active counter of the queue answers 404 `not_found`. Field errors: `/name` gives `required` or `too_long`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int				true	"Queue id"									minimum(1)
// @Param			counterId		path		int				true	"Counter id"								minimum(1)
// @Param			Idempotency-Key	header		string			true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		renameRequest	true	"The new name"
// @Success		200				{object}	list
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
// @Router			/queues/{queueId}/counters/{counterId} [patch]
func (h *Handler) rename(w http.ResponseWriter, r *http.Request) {
	queueID, counterID, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req renameRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.Rename(r.Context(), userID(r), idem, queueID, counterID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Work at a counter
// @Description	Puts the caller on the counter, moving them off any other counter of the queue. A member is on at most one counter. Raises the queue's version by one and writes a `counter_member_assigned` event. A change that changes nothing answers 200 with the list, without a new version or event. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change. Needs `ticket.operate` (every role). Host and manager put other members on counters with PATCH /queues/{queueId}/members/{userId}.
// @Description	A `counterId` that is not an active counter of the queue answers 404 `not_found`. A closed counter can be joined.
// @Description	The last member on a counter with a `called` or `serving` ticket cannot move to another one: 409 `counter_busy`, until those people are served, skipped, removed or moved back, or another member joins.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			counterId		path		int		true	"Counter id"								minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	list
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"counter_busy"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/counters/{counterId}/join [post]
func (h *Handler) join(w http.ResponseWriter, r *http.Request) {
	queueID, counterID, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Join(r.Context(), userID(r), idem, queueID, counterID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Leave your counter
// @Description	Takes the caller off their counter. While another member stays on it, its tickets stay too. Raises the queue's version by one and writes a `counter_member_assigned` event; a caller on no counter changes nothing. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change. Needs `ticket.operate` (every role).
// @Description	The last member on a counter with a `called` or `serving` ticket cannot leave it: 409 `counter_busy`, until those people are served, skipped, removed or moved back, or another member joins.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	list
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"counter_busy"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/counters/leave [post]
func (h *Handler) leave(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Leave(r.Context(), userID(r), idem, queueID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Open a counter
// @Description	Sets the counter's state to `open`. It can be called to again. Raises the queue's version by one and writes a `counter_opened` event. A counter that is not `closed` answers 409 `invalid_transition` with `current_state`. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change. Needs `ticket.operate` and the caller on that counter, or `ticket.operate_any_counter` (host or manager), which works at any counter without being on it; anyone else gets 403 `forbidden` with that `required_permission`.
// @Description	A `counterId` that is not an active counter of the queue answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			counterId		path		int		true	"Counter id"								minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	list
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
// @Router			/queues/{queueId}/counters/{counterId}/open [post]
func (h *Handler) open(w http.ResponseWriter, r *http.Request) {
	queueID, counterID, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Open(r.Context(), userID(r), idem, queueID, counterID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Close a counter
// @Description	Sets the counter's state to `closed`. Calls to it answer 409 `counter_closed`; a counter with a `called` or `serving` ticket cannot close, whoever closes it: 409 `counter_busy`, until those people are served, skipped, removed or moved back. Raises the queue's version by one and writes a `counter_closed` event. A counter that is not `open` answers 409 `invalid_transition` with `current_state`. Answers with every counter of the queue as GET /queues/{queueId}/counters does, at the version after the change. Needs `ticket.operate` and the caller on that counter, or `ticket.operate_any_counter` (host or manager), which works at any counter without being on it; anyone else gets 403 `forbidden` with that `required_permission`.
// @Description	A `counterId` that is not an active counter of the queue answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			counters
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			counterId		path		int		true	"Counter id"								minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	list
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state), counter_busy"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/counters/{counterId}/close [post]
func (h *Handler) close(w http.ResponseWriter, r *http.Request) {
	queueID, counterID, ok := h.ids(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.Close(r.Context(), userID(r), idem, queueID, counterID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func (h *Handler) ids(w http.ResponseWriter, r *http.Request) (int64, int64, bool) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return 0, 0, false
	}
	id, err := strconv.ParseInt(chi.URLParam(r, "counterId"), 10, 64)
	if err != nil || id < 1 {
		queuecmd.WriteError(w, r, h.logger, errNotFound)
		return 0, 0, false
	}
	return queueID, id, true
}

func (h *Handler) queueID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, "queueId"), 10, 64)
	if err != nil || id < 1 {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return 0, false
	}
	return id, true
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
