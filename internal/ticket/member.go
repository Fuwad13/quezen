package ticket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/zap"
)

type MemberHandler struct {
	svc         *Service
	requireUser func(http.Handler) http.Handler
	logger      *zap.SugaredLogger
}

func NewMemberHandler(svc *Service, requireUser func(http.Handler) http.Handler, logger *zap.SugaredLogger) *MemberHandler {
	return &MemberHandler{svc: svc, requireUser: requireUser, logger: logger}
}

func (h *MemberHandler) Routes(r chi.Router) {
	r.Group(func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/queues/{queueId}/tickets", h.list)
		r.Post("/queues/{queueId}/tickets", h.walkIn)
		r.Get("/queues/{queueId}/tickets/{ticketId}", h.get)
		r.Post("/queues/{queueId}/call-next", h.callNext)
		r.Post("/queues/{queueId}/tickets/{ticketId}/call", h.call)
		r.Get("/queues/{queueId}/dashboard", h.dashboard)
		r.Post("/queues/{queueId}/tickets/{ticketId}/start-serving", h.startServing)
		r.Post("/queues/{queueId}/tickets/{ticketId}/serve", h.serve)
		r.Post("/queues/{queueId}/tickets/{ticketId}/skip", h.skip)
		r.Post("/queues/{queueId}/tickets/{ticketId}/remove", h.remove)
		r.Post("/queues/{queueId}/tickets/{ticketId}/move-back", h.moveBack)
		r.Post("/queues/{queueId}/events/{version}/undo", h.undo)
	})
}

// @Summary		List a queue's tickets
// @Description	The line as members see it, page by page. `status=active` (the default) lists serving tickets first, then called tickets, each oldest call first, then waiting tickets in line order; `status=ended` lists finished tickets, most recently ended first. Needs `queue.view` (every member), so this route never answers 403.
// @Description	`position` and `people_ahead` count waiting tickets in front: the first waiting ticket is position 1 with 0 ahead. A called or serving ticket has 0 ahead and no position; a finished ticket has neither. `service_started_at` is set when service started and kept after the ticket is served or removed; it is null otherwise. `phone` is left out when the joiner gave none; `phone.full` holds the full number for every member: host, manager and staff all have `ticket.view_phone`.
// @Description	Page with `limit` and the `next_cursor` from the previous page, keeping the same `status`; `next_cursor` is null on the last page. `version` is the queue version the page was read at. A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int		true	"Queue id"		minimum(1)
// @Param			status	query		string	false	"Which tickets"	Enums(active, ended)	default(active)
// @Param			limit	query		int		false	"Page size"		minimum(1)				maximum(200)	default(50)
// @Param			cursor	query		string	false	"next_cursor from the previous page"
// @Success		200		{object}	memberTicketPage
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		422		{object}	httpx.Problem	"validation_failed: status unknown, limit out of range, or cursor not from this list"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/tickets [get]
func (h *MemberHandler) list(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	limit := 0
	if raw := query.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			h.writeError(w, r, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "invalid_format", Message: "must be a whole number"}))
			return
		}
		if n == 0 {
			n = -1
		}
		limit = n
	}
	page, err := h.svc.ListTickets(r.Context(), memberID(r), queueID, query.Get("status"), limit, query.Get("cursor"))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, page)
}

// @Summary		Get a ticket as a member
// @Description	One ticket of the queue, as in the ticket list. Needs `queue.view` (every member), so this route never answers 403. A ticket of another queue, an unknown ticket, or a queue the caller is not a member of answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId		path		int	true	"Queue id"	minimum(1)
// @Param			ticketId	path		int	true	"Ticket id"	minimum(1)
// @Success		200			{object}	memberTicket
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/tickets/{ticketId} [get]
func (h *MemberHandler) get(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	ticketID, ok := h.ticketID(w, r)
	if !ok {
		return
	}
	view, err := h.svc.MemberTicket(r.Context(), memberID(r), queueID, ticketID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

// @Summary		Call the next ticket
// @Description	Calls the first waiting ticket: whoever is first when the server takes the queue lock, not whoever the member saw. Two presses at once call two different tickets, or the second answers 409 `nobody_waiting`. Several tickets may be called at the same time. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff).
// @Description	Answers the queue's new `version` and the called ticket. Send no body, or a `CallRequest`.
// @Description	Counters: the ticket is called to the counter in the optional body's `counter_id`, else the caller's counter, else the queue's only counter. Staff call only to their own counter, or to the only counter when they are on none; another counter, or no counter in a queue with 2 or more, answers 403 `forbidden` with `required_permission` `ticket.operate_any_counter`. Host and manager (`ticket.operate_any_counter`) call to any counter, and on no counter in a queue with 2 or more counters must send `counter_id`, else 422 `{"pointer": "/counter_id", "code": "required"}`. A `counter_id` that is not an active counter of the queue gives `not_allowed`. A closed counter answers 409 `counter_closed`. Several tickets can be called to one counter. The ticket's `counter_id` is set, and joiners see the counter's name.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per press and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int			true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string		true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		callRequest	false	"The counter to call to"
// @Success		200				{object}	ticketCommandResult
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"nobody_waiting, counter_closed"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/call-next [post]
func (h *MemberHandler) callNext(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req callRequest
	if !readOptionalBody(w, r, &req) {
		return
	}
	resp, err := h.svc.CallNext(r.Context(), memberID(r), idem, queueID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Call a chosen ticket
// @Description	Calls one waiting ticket, in or out of line order. A ticket that is not waiting answers 409 `invalid_transition` with `current_state`. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version` and the called ticket. Send no body, or a `CallRequest`.
// @Description	Counters: the ticket is called to the counter in the optional body's `counter_id`, else the caller's counter, else the queue's only counter. Staff call only to their own counter, or to the only counter when they are on none; another counter, or no counter in a queue with 2 or more, answers 403 `forbidden` with `required_permission` `ticket.operate_any_counter`. Host and manager (`ticket.operate_any_counter`) call to any counter, and on no counter in a queue with 2 or more counters must send `counter_id`, else 422 `{"pointer": "/counter_id", "code": "required"}`. A `counter_id` that is not an active counter of the queue gives `not_allowed`. A closed counter answers 409 `counter_closed`. Several tickets can be called to one counter. The ticket's `counter_id` is set, and joiners see the counter's name.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int			true	"Queue id"									minimum(1)
// @Param			ticketId		path		int			true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string		true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		callRequest	false	"The counter to call to"
// @Success		200				{object}	ticketCommandResult
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state), counter_closed"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/tickets/{ticketId}/call [post]
func (h *MemberHandler) call(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	ticketID, ok := h.ticketID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req callRequest
	if !readOptionalBody(w, r, &req) {
		return
	}
	resp, err := h.svc.CallTicket(r.Context(), memberID(r), idem, queueID, ticketID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func readOptionalBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		_ = httpx.WriteProblem(w, r, http.StatusBadRequest, "malformed_request", "Malformed request body")
		return false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return httpx.ReadBody(w, r, dst)
}

// @Summary		Start serving a called ticket
// @Description	Marks a called ticket as being served, when the person reaches the counter: its state becomes `serving` and `service_started_at` is set; `called_at` is kept. A ticket in any other state answers 409 `invalid_transition` with `current_state`. Only one ticket per counter can be in service at a time: while another ticket at the same counter is `serving`, this answers 409 `counter_busy`; serve, move back or remove that ticket first. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version`, the ticket, and `undo` (action `ticket_serving_started`): undoing it within 10 seconds puts the ticket back to `called`. People in line see the number in `serving_numbers` on the public queue and the joiner ticket. Send no body.
// @Description	Counters: a called or serving ticket can only be acted on at its counter: by a member on it, by anyone on no counter when the queue has one counter, or with `ticket.operate_any_counter` (host or manager). Anyone else gets 403 `forbidden` with that `required_permission`. Waiting tickets need only `ticket.operate`. A closed counter's tickets can still be acted on.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			ticketId		path		int		true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	ticketCommandResult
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
// @Router			/queues/{queueId}/tickets/{ticketId}/start-serving [post]
func (h *MemberHandler) startServing(w http.ResponseWriter, r *http.Request) {
	h.ticketCommand(w, r, h.svc.StartServing)
}

// @Summary		Serve a ticket
// @Description	Marks a serving or called ticket as served and ends it; a called ticket can be served without starting service first, and then has no `service_started_at`. A ticket in any other state answers 409 `invalid_transition` with `current_state`. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version` and the ticket. Send no body.
// @Description	Counters: a called or serving ticket can only be acted on at its counter: by a member on it, by anyone on no counter when the queue has one counter, or with `ticket.operate_any_counter` (host or manager). Anyone else gets 403 `forbidden` with that `required_permission`. Waiting tickets need only `ticket.operate`. A closed counter's tickets can still be acted on.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			ticketId		path		int		true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	ticketCommandResult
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
// @Router			/queues/{queueId}/tickets/{ticketId}/serve [post]
func (h *MemberHandler) serve(w http.ResponseWriter, r *http.Request) {
	h.ticketCommand(w, r, h.svc.ServeTicket)
}

// @Summary		Skip a called ticket
// @Description	Ends a called ticket as `no_show`. A ticket in any other state, including `serving`, answers 409 `invalid_transition` with `current_state`. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version` and the ticket. Send no body.
// @Description	Counters: a called or serving ticket can only be acted on at its counter: by a member on it, by anyone on no counter when the queue has one counter, or with `ticket.operate_any_counter` (host or manager). Anyone else gets 403 `forbidden` with that `required_permission`. Waiting tickets need only `ticket.operate`. A closed counter's tickets can still be acted on.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			ticketId		path		int		true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	ticketCommandResult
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
// @Router			/queues/{queueId}/tickets/{ticketId}/skip [post]
func (h *MemberHandler) skip(w http.ResponseWriter, r *http.Request) {
	h.ticketCommand(w, r, h.svc.SkipTicket)
}

// @Summary		Remove a ticket
// @Description	Ends a waiting, called or serving ticket as `removed`. A finished ticket answers 409 `invalid_transition` with `current_state`. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version` and the ticket. Send no body.
// @Description	Counters: a called or serving ticket can only be acted on at its counter: by a member on it, by anyone on no counter when the queue has one counter, or with `ticket.operate_any_counter` (host or manager). Anyone else gets 403 `forbidden` with that `required_permission`. Waiting tickets need only `ticket.operate`. A closed counter's tickets can still be acted on.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			ticketId		path		int		true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	ticketCommandResult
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
// @Router			/queues/{queueId}/tickets/{ticketId}/remove [post]
func (h *MemberHandler) remove(w http.ResponseWriter, r *http.Request) {
	h.ticketCommand(w, r, h.svc.RemoveTicket)
}

// @Summary		Move a ticket back in line
// @Description	Moves a waiting, called or serving ticket further down the line; it becomes waiting and loses its call time, its `counter_id` and `service_started_at`. `mode=places` moves it back `places` places (1 to 500), counting a called or serving ticket as having 0 people ahead, so a called ticket moved back 2 waits with 2 ahead at position 3. `mode=end` puts it last. The result is clamped to the end of the line, and a called ticket with nobody else waiting becomes waiting at position 1.
// @Description	A waiting ticket that is already last answers 409 `already_last` and nothing changes. A finished ticket answers 409 `invalid_transition` with `current_state`. Send `places` only with `mode=places`; anything else answers 422 `validation_failed`. Works while the queue is open, paused or closed. Needs `ticket.operate` (host, manager or staff). A ticket of another queue or an unknown ticket answers 404 `not_found`.
// @Description	Answers the queue's new `version` and the moved ticket.
// @Description	Counters: a called or serving ticket can only be acted on at its counter: by a member on it, by anyone on no counter when the queue has one counter, or with `ticket.operate_any_counter` (host or manager). Anyone else gets 403 `forbidden` with that `required_permission`. Waiting tickets need only `ticket.operate`. A closed counter's tickets can still be acted on.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next; the same key with a different body answers 422 `idempotency_key_reused`.
// @Tags			tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int				true	"Queue id"									minimum(1)
// @Param			ticketId		path		int				true	"Ticket id"									minimum(1)
// @Param			Idempotency-Key	header		string			true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		moveBackRequest	true	"How far to move the ticket back"
// @Success		200				{object}	ticketCommandResult
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invalid_transition (with current_state), already_last"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/tickets/{ticketId}/move-back [post]
func (h *MemberHandler) moveBack(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	ticketID, ok := h.ticketID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req moveBackRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	if errs := req.validate(); errs != nil {
		h.writeError(w, r, queuecmd.ValidationFailed(errs...))
		return
	}
	resp, err := h.svc.MoveTicketBack(r.Context(), memberID(r), idem, queueID, ticketID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

type ticketCommandFunc func(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64) (queuecmd.Response, error)

func (h *MemberHandler) ticketCommand(w http.ResponseWriter, r *http.Request, fn ticketCommandFunc) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	ticketID, ok := h.ticketID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := fn(r.Context(), memberID(r), idem, queueID, ticketID)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func (h *MemberHandler) queueID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, ok := pathID(r, "queueId")
	if !ok {
		h.writeError(w, r, queuecmd.ErrNotFound)
	}
	return id, ok
}

func (h *MemberHandler) ticketID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, ok := pathID(r, "ticketId")
	if !ok {
		h.writeError(w, r, errTicketNotFound)
	}
	return id, ok
}

func (h *MemberHandler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	queuecmd.WriteError(w, r, h.logger, err)
}

func pathID(r *http.Request, name string) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, name), 10, 64)
	return id, err == nil && id > 0
}

func memberID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}

func (s *Service) ListTickets(ctx context.Context, userID uuid.UUID, queueID int64, status string, limit int, cursor string) (memberTicketPage, error) {
	if status == "" {
		status = statusActive
	}
	if status != statusActive && status != statusEnded {
		return memberTicketPage{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/status", Code: "invalid_format", Message: "must be active or ended"})
	}
	if limit == 0 {
		limit = defaultPageSize
	}
	if limit < 1 || limit > maxPageSize {
		return memberTicketPage{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "out_of_range", Message: "must be between 1 and 200"})
	}
	badCursor := queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/cursor", Code: "invalid_format", Message: "is not a cursor from this list"})
	active := repo.ListActiveTicketsParams{QueueID: queueID, RowLimit: int32(limit + 1)}
	ended := repo.ListEndedTicketsParams{QueueID: queueID, RowLimit: int32(limit + 1)}
	if cursor != "" {
		if status == statusActive {
			c, ok := decodeActiveCursor(cursor)
			if !ok {
				return memberTicketPage{}, badCursor
			}
			active.HasCursor, active.AfterGroup, active.AfterCalledAt, active.AfterOrderKey, active.AfterID = true, c.group, c.calledAt, c.orderKey, c.id
		} else {
			c, ok := decodeEndedCursor(cursor)
			if !ok {
				return memberTicketPage{}, badCursor
			}
			ended.HasCursor, ended.AfterEndedAt, ended.AfterID = true, c.endedAt, c.id
		}
	}
	var page memberTicketPage
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		row, err := viewQueue(ctx, q, queueID, userID)
		if err != nil {
			return err
		}
		fullPhone, err := showFullPhone(ctx, q, row, userID)
		if err != nil {
			return err
		}
		var rows []repo.Ticket
		if status == statusActive {
			rows, err = q.ListActiveTickets(ctx, active)
		} else {
			rows, err = q.ListEndedTickets(ctx, ended)
		}
		if err != nil {
			return fmt.Errorf("list tickets: %w", err)
		}
		page = memberTicketPage{Items: make([]memberTicket, 0, min(len(rows), limit)), Version: row.Version}
		if len(rows) > limit {
			rows = rows[:limit]
			var next string
			if status == statusActive {
				next = activeCursorOf(rows[limit-1]).encode()
			} else {
				next = endedCursorOf(rows[limit-1]).encode()
			}
			page.NextCursor = &next
		}
		var position *int32
		for _, t := range rows {
			if t.State == stateWaiting {
				if position == nil {
					if position, err = positionOf(ctx, q, t); err != nil {
						return err
					}
				} else {
					next := *position + 1
					position = &next
				}
			}
			page.Items = append(page.Items, newMemberTicket(t, position, fullPhone))
		}
		return nil
	})
	return page, err
}

func (s *Service) MemberTicket(ctx context.Context, userID uuid.UUID, queueID, ticketID int64) (memberTicket, error) {
	var view memberTicket
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		row, err := viewQueue(ctx, q, queueID, userID)
		if err != nil {
			return err
		}
		t, err := q.GetTicketInQueue(ctx, repo.GetTicketInQueueParams{ID: ticketID, QueueID: row.ID})
		if errors.Is(err, pgx.ErrNoRows) {
			return errTicketNotFound
		}
		if err != nil {
			return fmt.Errorf("get ticket: %w", err)
		}
		view, err = memberView(ctx, q, row, t, userID)
		return err
	})
	return view, err
}

func (s *Service) CallNext(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, req callRequest) (queuecmd.Response, error) {
	if err := req.validate(); err != nil {
		return queuecmd.Response{}, err
	}
	var at repo.Counter
	return s.ticketCommand(ctx, userID, idem, queueID,
		func(q *repo.Queries, row repo.Queue) (repo.Ticket, error) {
			var err error
			if at, err = counter.ForCall(ctx, q, row.ID, userID, req.CounterID); err != nil {
				return repo.Ticket{}, err
			}
			t, err := q.LockFirstWaiting(ctx, row.ID)
			if errors.Is(err, pgx.ErrNoRows) {
				return repo.Ticket{}, errNobodyWaiting
			}
			if err != nil {
				return repo.Ticket{}, fmt.Errorf("lock first waiting ticket: %w", err)
			}
			return t, nil
		},
		func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error) {
			return callTicket(ctx, q, t, false, at)
		},
	)
}

func (s *Service) CallTicket(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64, req callRequest) (queuecmd.Response, error) {
	if err := req.validate(); err != nil {
		return queuecmd.Response{}, err
	}
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID),
		func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error) {
			if t.State != stateWaiting {
				return ticketChange{}, queuecmd.TicketInvalidTransition(t.State)
			}
			at, err := counter.ForCall(ctx, q, row.ID, userID, req.CounterID)
			if err != nil {
				return ticketChange{}, err
			}
			ahead, err := q.CountWaitingAhead(ctx, repo.CountWaitingAheadParams{QueueID: t.QueueID, OrderKey: t.OrderKey})
			if err != nil {
				return ticketChange{}, fmt.Errorf("count people ahead: %w", err)
			}
			return callTicket(ctx, q, t, ahead > 0, at)
		},
	)
}

func callTicket(ctx context.Context, q *repo.Queries, t repo.Ticket, outOfOrder bool, at repo.Counter) (ticketChange, error) {
	called, err := q.CallTicket(ctx, repo.CallTicketParams{ID: t.ID, CounterID: pgtype.Int8{Int64: at.ID, Valid: true}})
	if err != nil {
		return ticketChange{}, fmt.Errorf("call ticket: %w", err)
	}
	return ticketChange{Ticket: called, Event: "ticket_called", Payload: map[string]any{"out_of_order": outOfOrder, "counter_id": at.ID}}, nil
}

func (s *Service) ServeTicket(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64) (queuecmd.Response, error) {
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID), endTicket(ctx, userID, stateServed, "ticket_served", stateCalled, stateServing))
}

func (s *Service) StartServing(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64) (queuecmd.Response, error) {
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID),
		func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error) {
			if t.State != stateCalled {
				return ticketChange{}, queuecmd.TicketInvalidTransition(t.State)
			}
			busy, err := q.OtherServingAtCounter(ctx, repo.OtherServingAtCounterParams{CounterID: t.CounterID, ID: t.ID})
			if err != nil {
				return ticketChange{}, fmt.Errorf("check ticket in service: %w", err)
			}
			if busy {
				return ticketChange{}, errCounterBusy
			}
			started, err := q.StartServingTicket(ctx, t.ID)
			if err != nil {
				return ticketChange{}, fmt.Errorf("start serving ticket: %w", err)
			}
			return ticketChange{Ticket: started, Event: "ticket_serving_started"}, nil
		},
	)
}

func (s *Service) SkipTicket(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64) (queuecmd.Response, error) {
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID), endTicket(ctx, userID, stateNoShow, "ticket_skipped", stateCalled))
}

func (s *Service) RemoveTicket(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64) (queuecmd.Response, error) {
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID), endTicket(ctx, userID, stateRemoved, "ticket_removed", stateWaiting, stateCalled, stateServing))
}

func endTicket(ctx context.Context, userID uuid.UUID, state, event string, from ...string) changeTicketFunc {
	return func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error) {
		if !slices.Contains(from, t.State) {
			return ticketChange{}, queuecmd.TicketInvalidTransition(t.State)
		}
		ended, err := q.EndTicket(ctx, repo.EndTicketParams{ID: t.ID, State: state, EndedBy: &userID})
		if err != nil {
			return ticketChange{}, fmt.Errorf("end ticket: %w", err)
		}
		return ticketChange{Ticket: ended, Event: event}, nil
	}
}

func (s *Service) MoveTicketBack(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, ticketID int64, req moveBackRequest) (queuecmd.Response, error) {
	return s.ticketCommand(ctx, userID, idem, queueID, lockTicket(ctx, ticketID),
		func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error) {
			if t.State != stateWaiting && t.State != stateCalled && t.State != stateServing {
				return ticketChange{}, queuecmd.TicketInvalidTransition(t.State)
			}
			var ahead int32
			if t.State == stateWaiting {
				var err error
				if ahead, err = q.CountWaitingAhead(ctx, repo.CountWaitingAheadParams{QueueID: t.QueueID, OrderKey: t.OrderKey}); err != nil {
					return ticketChange{}, fmt.Errorf("count people ahead: %w", err)
				}
			}
			counts, err := q.CountActiveTickets(ctx, t.QueueID)
			if err != nil {
				return ticketChange{}, fmt.Errorf("count waiting tickets: %w", err)
			}
			others := counts.Waiting
			if t.State == stateWaiting {
				others--
				if ahead >= others {
					return ticketChange{}, errAlreadyLast
				}
			}
			target := others
			payload := map[string]any{"mode": req.Mode}
			if req.Mode == moveBackPlaces {
				target = min(ahead+int32(*req.Places), others)
				payload["places"] = *req.Places
			}
			key, renumbered, err := placeOrderKey(ctx, q, t, target)
			if err != nil {
				return ticketChange{}, err
			}
			payload["renumbered"] = renumbered
			moved, err := q.MoveTicketBack(ctx, repo.MoveTicketBackParams{ID: t.ID, OrderKey: key})
			if err != nil {
				return ticketChange{}, fmt.Errorf("move ticket back: %w", err)
			}
			return ticketChange{Ticket: moved, Event: "ticket_moved_back", Payload: payload}, nil
		},
	)
}

func placeOrderKey(ctx context.Context, q *repo.Queries, t repo.Ticket, target int32) (int64, bool, error) {
	key, ok, err := neighbourOrderKey(ctx, q, t, target)
	if err != nil || ok {
		return key, false, err
	}
	if err := q.RenumberWaitingNegative(ctx, t.QueueID); err != nil {
		return 0, false, fmt.Errorf("negate waiting order keys: %w", err)
	}
	if err := q.RenumberWaiting(ctx, t.QueueID); err != nil {
		return 0, false, fmt.Errorf("renumber waiting order keys: %w", err)
	}
	key, ok, err = neighbourOrderKey(ctx, q, t, target)
	if err != nil {
		return 0, false, err
	}
	if !ok {
		return 0, false, errors.New("no order key gap after renumbering")
	}
	return key, true, nil
}

func neighbourOrderKey(ctx context.Context, q *repo.Queries, t repo.Ticket, target int32) (int64, bool, error) {
	keys, err := q.NeighbourOrderKeys(ctx, repo.NeighbourOrderKeysParams{QueueID: t.QueueID, TicketID: t.ID, Skip: max(target-1, 0)})
	if err != nil {
		return 0, false, fmt.Errorf("read neighbour order keys: %w", err)
	}
	switch len(keys) {
	case 0:
		return orderKeyStep, true, nil
	case 1:
		return keys[0] + orderKeyStep, true, nil
	}
	if keys[1]-keys[0] < 2 {
		return 0, false, nil
	}
	return keys[0] + (keys[1]-keys[0])/2, true, nil
}

type ticketChange struct {
	Ticket  repo.Ticket
	Event   string
	Payload map[string]any
}

type pickTicketFunc func(q *repo.Queries, row repo.Queue) (repo.Ticket, error)

type changeTicketFunc func(q *repo.Queries, row repo.Queue, t repo.Ticket) (ticketChange, error)

func lockTicket(ctx context.Context, ticketID int64) pickTicketFunc {
	return func(q *repo.Queries, row repo.Queue) (repo.Ticket, error) {
		t, err := q.LockTicketInQueue(ctx, repo.LockTicketInQueueParams{ID: ticketID, QueueID: row.ID})
		if errors.Is(err, pgx.ErrNoRows) {
			return repo.Ticket{}, errTicketNotFound
		}
		if err != nil {
			return repo.Ticket{}, fmt.Errorf("lock ticket: %w", err)
		}
		return t, nil
	}
}

func (s *Service) ticketCommand(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, pick pickTicketFunc, change changeTicketFunc) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.pool, queuecmd.UserScope(userID), idem, func(q *repo.Queries) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.TicketOperate)
		if err != nil {
			return 0, nil, err
		}
		t, err := pick(q, row)
		if err != nil {
			return 0, nil, err
		}
		if (t.State == stateCalled || t.State == stateServing) && t.CounterID.Valid {
			if err := counter.CheckAt(ctx, q, row.ID, userID, t.CounterID.Int64); err != nil {
				return 0, nil, err
			}
		}
		c, err := change(q, row, t)
		if err != nil {
			return 0, nil, err
		}
		updated, err := q.BumpQueueVersion(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("bump queue version: %w", err)
		}
		payload := map[string]any{"number": t.Number, "before": beforeOf(t)}
		for k, v := range c.Payload {
			payload[k] = v
		}
		if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{
			Type:     c.Event,
			Actor:    queuecmd.UserActor(userID),
			TicketID: &t.ID,
			Payload:  payload,
		}); err != nil {
			return 0, nil, err
		}
		if err := s.planner.Plan(ctx, q, updated.ID, updated.Version); err != nil {
			return 0, nil, err
		}
		view, err := memberView(ctx, q, updated, c.Ticket, userID)
		if err != nil {
			return 0, nil, err
		}
		undo, err := undoFor(ctx, q, updated.ID, updated.Version, c.Event, t.ID)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, ticketCommandResult{Version: updated.Version, Ticket: view, Undo: undo}, nil
	})
}

func viewQueue(ctx context.Context, q *repo.Queries, queueID int64, userID uuid.UUID) (repo.Queue, error) {
	row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
		UserID:     userID,
		Permission: access.QueueView,
		QueueID:    queueID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Queue{}, queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
	}
	if err != nil {
		return repo.Queue{}, fmt.Errorf("get queue: %w", err)
	}
	return row, nil
}

func showFullPhone(ctx context.Context, q *repo.Queries, row repo.Queue, userID uuid.UUID) (bool, error) {
	ok, err := q.HasQueuePermission(ctx, repo.HasQueuePermissionParams{
		Permission: access.TicketViewPhone,
		QueueID:    row.ID,
		UserID:     userID,
	})
	if err != nil {
		return false, fmt.Errorf("check phone permission: %w", err)
	}
	return ok, nil
}

func positionOf(ctx context.Context, q *repo.Queries, t repo.Ticket) (*int32, error) {
	if t.State != stateWaiting {
		return nil, nil
	}
	ahead, err := q.CountWaitingAhead(ctx, repo.CountWaitingAheadParams{QueueID: t.QueueID, OrderKey: t.OrderKey})
	if err != nil {
		return nil, fmt.Errorf("count people ahead: %w", err)
	}
	position := ahead + 1
	return &position, nil
}

func memberView(ctx context.Context, q *repo.Queries, row repo.Queue, t repo.Ticket, userID uuid.UUID) (memberTicket, error) {
	fullPhone, err := showFullPhone(ctx, q, row, userID)
	if err != nil {
		return memberTicket{}, err
	}
	position, err := positionOf(ctx, q, t)
	if err != nil {
		return memberTicket{}, err
	}
	return newMemberTicket(t, position, fullPhone), nil
}
