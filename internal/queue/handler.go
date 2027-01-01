package queue

import (
	"context"
	"encoding/json"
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

const (
	idempotencyHeader = queuecmd.IdempotencyHeader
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
			r.Get("/qr", h.qr)
			r.Patch("/", h.update)
			r.Delete("/", h.delete)
			r.Post("/pause", h.pause)
			r.Post("/resume", h.resume)
			r.Post("/close", h.close)
			r.Post("/reopen", h.reopen)
			r.Post("/numbering-reset", h.resetNumbering)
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
			h.writeError(w, r, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "invalid_format", Message: "must be a whole number"}))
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
// @Description	Creates a queue and makes the caller its host, in one transaction. The server picks the 12-character `slug` used in the join link. A user can host at most `limits.queues_per_host` queues (GET /meta; 10 unless an admin changed it) that are not deleted; one more answers 409 `host_queue_limit`.
// @Description	Omitted fields take their defaults: no description, no cap, `near_front_threshold` 3, `default_service_min` 5, `time_zone` UTC and `number_format` `{"prefix": "", "digits": 1}`; `"number_format": null` also takes the default. `show_full_phone` is deprecated and ignored: every member now sees full phone numbers, and `Queue.show_full_phone` is always `true`. It will be removed. `cap` is at most `limits.active_tickets_per_queue` (GET /meta; 500 unless an admin changed it), else 422 with `/cap` `out_of_range`. `time_zone` must be an IANA zone name such as `Asia/Dhaka`; the web app should send the browser's zone. An unknown zone answers 422 with the field error `{"pointer": "/time_zone", "code": "invalid_format"}`.
// @Description	`number_format` sets how ticket numbers are shown: `prefix` is 0 to 3 letters A to Z or digits, sent in any case and stored upper case, and `digits` (1 to 5) is the least number of digits, padded with zeros. With prefix `A` and 3 digits ticket 42 shows as `A042`; with no prefix it shows as `#42`. Numbers stay integers everywhere in the API; only their display changes. Field errors: `/number_format/prefix` gives `required`, `too_long` or `invalid_format`, and `/number_format/digits` gives `required` or `out_of_range`.
// @Description	`counter_count` (1 to 5, default 1) is how many service counters the queue has; they are created as "Counter 1" to "Counter N" in the same transaction. `public_names` (`none`, the default, or `first_name`) decides whether the public queue page and joiners see the first name of each ticket called or in service. `tv_view` (`counters`, the default, or `list`) is the view the queue's public TV page shows: a board of the counters or one list. `wait_display` (`range`, the default, or `single`) is how the join and ticket pages show the expected wait: as a range or as one number. `join_access` (`anyone`, the default, or `signed_in`) decides who can join: everyone, guests included, or only people signed in to an account.
// @Description	`phone_country` is the default country for phone numbers staff type in, as an ISO 3166-1 alpha-2 code such as `BD`, sent in any case and stored upper case; Kosovo's `XK` is accepted too. Left out or null means the host has not chosen, and clients fall back to `time_zone`; anything else, an empty string included, answers 422 with the field error `{"pointer": "/phone_country", "code": "invalid_format"}`. It is only a hint for clients: `POST /queues/{queueId}/tickets` still takes phones in E.164 form from any country.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry within 24 hours replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`. After 24 hours the answer is gone, so don't retry with an old key.
// @Tags			queues
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		createQueueRequest	true	"The new queue"
// @Success		201				{object}	View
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
	idem, ok := queuecmd.ReadIdempotency(w, r)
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
	queuecmd.WriteResponse(w, resp)
}

// @Summary		Get a queue
// @Description	The queue's settings, its `join_url`, and `my_access`: the caller's role and permissions, so the app can hide controls the caller cannot use. The server still checks every request. Needs `queue.view` (every member).
// @Description	`show_full_phone` is deprecated and always `true`: every member (host, manager and staff) sees full phone numbers. It will be removed.
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	View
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
// @Description	JSON merge patch: send only the fields to change, at least one. `null` clears `description`, `cap` or `phone_country`; the other fields cannot be null. Ticket order never changes, and lowering `cap` below the active count keeps every ticket. A new `cap` is at most `limits.active_tickets_per_queue` (GET /meta), else 422 with `/cap` `out_of_range`; a cap the queue already has stays valid when the limit is lowered. The last write wins. Answers with the updated queue. Needs `queue.update` (host or manager).
// @Description	`show_full_phone` is deprecated and ignored: every member now sees full phone numbers. A patch with only `show_full_phone` answers 200 with the queue as it is, without a new version or event; with other fields it is left out of the change. It will be removed.
// @Description	Field errors in the 422 `validation_failed` answer: an empty body gives `{"pointer": "", "code": "no_fields"}`, which belongs to the whole form; `null` for a field that cannot be cleared gives `not_allowed`; an unknown `time_zone` (it must be an IANA zone name such as `Asia/Dhaka`) gives `invalid_format`.
// @Description	`number_format` replaces the whole format, so send both `prefix` and `digits`; `null` gives `{"pointer": "/number_format", "code": "not_allowed"}` and an unknown field inside it gives `unknown_field`. Changing it does not renumber tickets: only how numbers are shown changes, in every view and in notifications sent after the change.
// @Description	`number_format` sets how ticket numbers are shown: `prefix` is 0 to 3 letters A to Z or digits, sent in any case and stored upper case, and `digits` (1 to 5) is the least number of digits, padded with zeros. With prefix `A` and 3 digits ticket 42 shows as `A042`; with no prefix it shows as `#42`. Numbers stay integers everywhere in the API; only their display changes. Field errors: `/number_format/prefix` gives `required`, `too_long` or `invalid_format`, and `/number_format/digits` gives `required` or `out_of_range`.
// @Description	`counter_count` (1 to 5) also needs `counter.manage` (host or manager), else 403 `forbidden` with that `required_permission`. Raising it adds counters named "Counter N", skipping names in use. To add one counter or delete a chosen one, use POST /queues/{queueId}/counters and DELETE /queues/{queueId}/counters/{counterId}. Lowering it removes the counters with the highest positions; if any of them has a ticket called or in service it answers 409 `counter_busy` and nothing changes, and members on removed counters are left on no counter. `public_names` (whether the public queue page and joiners see the first name of each ticket called or in service) is `none` or `first_name`, else `not_allowed`. `tv_view` (the view the queue's public TV page shows) is `counters` or `list`, else `not_allowed`; an open TV page gets the change through GET /public/queues/{slug}/stream. `wait_display` (how the join and ticket pages show the expected wait) is `range` or `single`, else `not_allowed`; open pages get the change through their streams. `join_access` (who can join) is `anyone` or `signed_in`, else `not_allowed`. With `signed_in`, a join without an account answers 403 `sign_in_required`; tickets already in line stay, staff can still add walk-ins, and open pages get the change through their streams. A patch that only sets `counter_count` writes a `counters_changed` event with `{from, to}`; with other fields it writes `queue_updated` with `counter_count` in `fields`.
// @Description	`phone_country` is the default country for phone numbers staff type in, as an ISO 3166-1 alpha-2 code such as `BD`, sent in any case and stored upper case; Kosovo's `XK` is accepted too. `null` clears it, and clients then fall back to `time_zone`; anything else, an empty string included, answers 422 with the field error `{"pointer": "/phone_country", "code": "invalid_format"}`. It is only a hint for clients: `POST /queues/{queueId}/tickets` still takes phones in E.164 form from any country. Changing it does not touch saved numbers.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		updateQueueRequest	true	"Fields to change"
// @Success		200				{object}	View
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"counter_busy"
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
	idem, ok := queuecmd.ReadIdempotency(w, r)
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
// @Success		200				{object}	View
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
// @Success		200				{object}	View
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
// @Description	Open or paused to closed. `keep_serving` keeps the active tickets so the team can finish the line; `cancel_all` ends every active ticket (waiting, called or serving) as cancelled. A closed queue refuses joins. A closed queue answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		closeQueueRequest	true	"What happens to active tickets"
// @Success		200				{object}	View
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
	idem, ok := queuecmd.ReadIdempotency(w, r)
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
// @Description	Closed to open. Ticket numbering carries on from where it stopped; POST /queues/{queueId}/numbering-reset starts it again at 1. Any other state answers 409 `invalid_transition` with `current_state`. Needs `queue.update` (host or manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	View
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

// @Summary		Restart ticket numbers at 1
// @Description	Starts a new numbering period: the next ticket is number 1, `next_number` becomes 1 and `numbering_epoch` rises by 1. The queue keeps its state, slug, join link, settings, counters and members. Finished tickets keep their numbers in history and their links keep working, so one day's history can hold the same number twice. It cannot be undone, and an undo still open for an earlier ticket action ends with it (409 `undo_not_allowed`).
// @Description	Works while the queue is open, paused or closed, but only with nobody in line: while any ticket is waiting, called or being served it answers 409 `numbering_reset_blocked` and nothing changes. When `next_number` is already 1 it answers 200 with the queue as it is, leaving `version` and `numbering_epoch` alone. Needs `queue.update` (host or manager). Send no body.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			queues
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	View
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"numbering_reset_blocked"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/numbering-reset [post]
func (h *Handler) resetNumbering(w http.ResponseWriter, r *http.Request) {
	h.simpleCommand(w, r, h.svc.ResetNumbering)
}

// @Summary		Delete a queue
// @Description	Closes the queue, ends its active tickets as cancelled and removes it from every member's list at once. Its public and ticket links answer 410 `queue_deleted` for a while (7 days unless the instance sets another period); then the server removes the queue with its tickets, names, phone numbers and history for good, and the links answer 404 `not_found`. Needs `queue.delete` (host only).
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

type simpleCommandFunc func(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error)

func (h *Handler) simpleCommand(w http.ResponseWriter, r *http.Request, fn simpleCommandFunc) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	h.respond(w, r)(fn(r.Context(), userID(r), idem, queueID))
}

func (h *Handler) respond(w http.ResponseWriter, r *http.Request) func(queuecmd.Response, error) {
	return func(resp queuecmd.Response, err error) {
		queuecmd.Respond(w, r, h.logger, resp, err)
	}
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
