package ticket

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

type Handler struct {
	svc          *Service
	logger       *zap.SugaredLogger
	limiter      *ratelimiter.Limiter
	optionalUser func(http.Handler) http.Handler
	requireUser  func(http.Handler) http.Handler
}

func NewHandler(svc *Service, logger *zap.SugaredLogger, limiter *ratelimiter.Limiter) *Handler {
	return &Handler{svc: svc, logger: logger, limiter: limiter}
}

func (h *Handler) Routes(r chi.Router) {
	r.Route("/public/queues/{slug}", func(r chi.Router) {
		r.Get("/", h.publicQueue)
		r.With(middlewareOr(h.optionalUser)).Post("/tickets", h.join)
	})
	r.Get("/tickets/{ticketToken}", h.ticket)
	r.Patch("/tickets/{ticketToken}", h.setNotifications)
	r.Post("/tickets/{ticketToken}/leave", h.leave)
	r.Post("/tickets/{ticketToken}/push-subscriptions", h.subscribePush)
	r.Delete("/tickets/{ticketToken}/push-subscriptions/{subscriptionId}", h.unsubscribePush)
	h.meRoutes(r)
}

func joinChecks(client, slug string, acct *account) []ratelimiter.Check {
	checks := []ratelimiter.Check{
		{ID: ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP}, Key: client + "|" + slug},
		{ID: ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.IP}, Key: client},
	}
	if acct != nil {
		id := acct.ID.String()
		checks = append(checks,
			ratelimiter.Check{ID: ratelimiter.ID{Name: ratelimiter.JoinQueue, Scope: ratelimiter.User}, Key: id + "|" + slug},
			ratelimiter.Check{ID: ratelimiter.ID{Name: ratelimiter.JoinTotal, Scope: ratelimiter.User}, Key: id},
		)
	}
	return checks
}

// @Summary		Get a queue's public page
// @Description	What a visitor sees at the queue's public link: name, state, whether it takes joins and why not, how many people are waiting and the expected wait for someone joining now. No sign-in. Shows counts and ticket numbers, and the first names of people called or being served only when the queue's `public_names` is `first_name`; never a full name, phone, ref or token. `phone_visibility` is always `full`: every member of the team (host, manager and staff) sees the full number of a joiner who gives one, so the join page can say so.
// @Description	`serving_number` is the number of the most recently called ticket still being called, null when there is none; a ticket leaves it when its service starts. `serving_numbers` holds the numbers of tickets being served, earliest start first, empty when none (at most one until counters arrive). `front_numbers` holds the numbers of the first 7 waiting tickets in queue order, empty when nobody waits. `next_number` is the number the next ticket gets; someone else may take it first, so the join answer decides. Every number is an integer; show it with `number_format`: `prefix` then the number padded with zeros to `digits`, or `#` and the padded number when `prefix` is empty (`A042`, `#42`).
// @Description	`counters` lists the queue's counters by position, with `name`, `state` (`open` or `closed`), `serving` (the ticket in service there, at most one, with `name`, the joiner's first name, only when the queue's `public_names` is `first_name`), `called_tickets` (the tickets called to it, oldest call first, each with its `number` and, under the same rule, `name`) and `called` (the same tickets as numbers only). Never a phone, ref or token. `serving_number`, `serving_numbers` and `front_numbers` stay for clients that show one rail.
// @Description	`tv_view` is the view the host picked for the queue's public TV page: `counters` (a board of the counters) or `list` (one list). `wait_display` is how the host wants the wait shown to joiners: `range` (`min_minutes` to `max_minutes`) or `single` (`minutes`); `ewt` carries all three either way. `join_access` is who can join: `anyone`, guests included, or `signed_in`, only people signed in to an account. Needing to sign in is not a `blocked_reason`: `accepts_joins` stays true, so read `join_access` to decide whether to ask a visitor to sign in first. An open page gets a change to any of these through the stream.
// @Description	`blocked_reason` is `paused`, `closed` or `full` (the queue's cap or the instance's active-ticket limit, `limits.active_tickets_per_queue` in GET /meta), and null while `accepts_joins` is true. `ewt.status` is `estimate` with `minutes`, `next` when nobody is waiting, `paused` while paused, and `none` when the queue is closed or when people are waiting and no counter is open. `min_minutes` and `max_minutes` are the range the wait is likely to fall in, about two times in three, wider when recent service times varied more and in longer lines. They are set with `minutes` and null otherwise. The wait moves with time while `version` stays the same, down until the next call is due and up once that call is late, so fetch this route again about every 30 seconds while the page is visible and use the answer even when its `version` is the one already shown. `channels.web_push` is true when the instance has Web Push set up and the queue has it on (the default), so the page can offer push notifications; `channels.sms` is false, as SMS is not offered yet.
// @Tags			public
// @Produce		json,application/problem+json
// @Param			slug	path		string	true	"The queue's public slug"
// @Success		200		{object}	publicQueue
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		410		{object}	httpx.Problem	"queue_deleted"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/public/queues/{slug} [get]
func (h *Handler) publicQueue(w http.ResponseWriter, r *http.Request) {
	view, err := h.svc.PublicQueue(r.Context(), chi.URLParam(r, "slug"))
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

// @Summary		Join a queue
// @Description	Takes a ticket in the queue, signed in or, unless the queue's `join_access` is `signed_in`, as a guest. Send a new `Idempotency-Key` UUID per join and reuse it on retries: a retry with the same key and body answers 200 with the same `token` and the ticket as it is now, and the same key with a different body answers 422 `idempotency_key_reused`.
// @Description	The `token` is the joiner's way back to the ticket: keep it and open `status_url`. It is a credential, and the server does not store it. A guest who loses it can ask the queue's staff, who can get the same link again with `GET /queues/{queueId}/tickets/{ticketId}/link`. `Location` points at the ticket in the API, `/api/v1/tickets/{token}`. `ticket` and `queue` are the same as in `GET /tickets/{ticketToken}`.
// @Description	`display_name` is trimmed and must be 1 to 40 characters. Leave `phone` out, null or empty: text messages are not available yet, so any phone answers 422 `sms_not_enabled`.
// @Description	Sign-in is optional while the queue's `join_access` is `anyone`. When it is `signed_in`, a join without an access token answers 403 `sign_in_required`, after the checks for a paused or closed queue and before the one for a full queue: ask the user to sign in, then send the join again; the same key still works, as a refused join is not stored. A retry of a guest join made before the setting changed still answers 200 with its ticket. Guests send no access token and must send `display_name`. A signed-in caller (Authorization header or `__Host-qa_at` cookie; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`) joins with their account: the ticket belongs to the account and shows up in `GET /me/tickets` on any device, and a missing or blank `display_name` becomes the account's display name cut to 40 characters. No queue role is needed and joining grants none. An account holds one active ticket per queue: another join answers 409 `already_in_queue` with `ticket_ref`, the ticket to open with `GET /me/tickets/{ticketRef}`. A key used by one caller answers 422 `idempotency_key_reused` for any other caller.
// @Description	An access token that is sent but expired answers 401 `token_expired`: refresh and retry with the same key, and if the refresh fails, join as a guest, or ask the user to sign in when `join_access` is `signed_in`. A disabled account answers 401 `account_disabled`, and a token that is invalid or a malformed Authorization header 401 `unauthenticated`.
// @Description	Joins are limited per client (an IP address; an IPv6 address counts as its /64) and, when signed in, per account, both per queue and in total, on top of the API-wide limit. An admin can change the numbers. Each limit allows its full number at once, then refills evenly over its window. A join refused with 429 uses none of the join quota, and neither does a request refused before the limit check: 400, 401, 403 `origin_mismatch`, 422 `validation_failed` or `sms_not_enabled`, or a slug that is not 12 letters or digits. Every other join counts, a retry with the same key and one refused with 403 `sign_in_required` included.
// @Description	Every answer after the limit check, errors such as 403 `sign_in_required`, 409 and 410 included, carries `RateLimit-Policy` and `RateLimit` for the join limit with the least left, or on a 429 the one that refused. Neither is sent when none of the join limits that apply to the caller is enforced.
// @Tags			public
// @Accept			json
// @Produce		json,application/problem+json
// @Param			slug			path		string				true	"The queue's public slug"
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this join"	format(uuid)
// @Param			body			body		joinRequest			true	"Who is joining; display_name may be left out when signed in"
// @Success		200				{object}	joinResponse		"A retry of an earlier join: the same ticket as it is now"
// @Success		201				{object}	joinResponse		"Joined"
// @Header			200,201			{string}	Location			"/api/v1/tickets/{token}, the ticket in the API"
// @Failure		400				{object}	httpx.Problem		"idempotency_key_required, malformed_request"
// @Failure		401				{object}	httpx.Problem		"unauthenticated, token_expired or account_disabled, only when an access token is sent"
// @Failure		403				{object}	httpx.Problem		"origin_mismatch, sign_in_required"
// @Failure		404				{object}	httpx.Problem		"not_found"
// @Failure		409				{object}	httpx.Problem		"queue_paused, queue_closed, queue_full, already_in_queue (with ticket_ref)"
// @Failure		410				{object}	httpx.Problem		"queue_deleted"
// @Failure		422				{object}	httpx.Problem		"validation_failed, sms_not_enabled, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem		"rate_limited"
// @Header			429				{integer}	Retry-After			"Seconds to wait before retrying"
// @Header			200,201,429		{string}	RateLimit-Policy	"The join limit reported, as join_queue_ip;q=20;w=60 with the name in double quotes: q joins at once, refilled over w seconds. Names are join_queue or join_total followed by _ip or _user. Not sent when a 429 comes from the API-wide limit"
// @Header			200,201,429		{string}	RateLimit			"What is left of that limit, as join_queue_ip;r=19;t=3 with the name in double quotes: r joins left now, t seconds until the whole quota is back. On a 429, Retry-After is when the next join is allowed, which can be sooner than t. Not sent when a 429 comes from the API-wide limit"
// @Failure		500				{object}	httpx.Problem		"internal_error"
// @Failure		503				{object}	httpx.Problem		"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After			"Seconds to wait before retrying, sent with queue_busy"
// @Router			/public/queues/{slug}/tickets [post]
func (h *Handler) join(w http.ResponseWriter, r *http.Request) {
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req joinRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	acct := accountFrom(r)
	name, err := checkJoin(req, acct)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	slug := chi.URLParam(r, "slug")
	if !validSlug(slug) {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return
	}
	d := h.limiter.Allow(r.Context(), joinChecks(httpx.ClientKey(r), slug, acct)...)
	httpx.SetRateLimitHeaders(w.Header(), d.Policy)
	if !d.Allowed {
		httpx.WriteRateLimited(w, r, d)
		return
	}
	resp, token, err := h.svc.Join(r.Context(), slug, idem, name, acct)
	if err == nil {
		w.Header().Set("Location", ticketPath+token)
	}
	queuecmd.Respond(w, r, h.logger, resp, err)
}
