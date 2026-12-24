package channel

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
		r.Get("/queues/{queueId}/channels", h.list)
		r.Put("/queues/{queueId}/channels/web-push", h.setWebPush)
		r.Get("/queues/{queueId}/notification-texts", h.listTexts)
		r.Put("/queues/{queueId}/notification-texts/{message}", h.setText)
		r.Delete("/queues/{queueId}/notification-texts/{message}", h.resetText)
	})
}

// @Summary		List a queue's notification channels
// @Description	Every channel the API knows, in a fixed order: `web_push`, then `sms`. `available` says whether this instance can offer the channel: Web Push needs the instance's VAPID keys, and SMS is not offered yet, so it is always `false`. `enabled` is the queue's own setting: Web Push is on by default, and SMS is off. A channel is in use only when it is both available and enabled; joiners see that combined value as `channels` on the public queue page and their ticket. Needs `queue.view` (every member).
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			channels
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	channelList
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/channels [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	list, err := h.svc.List(r.Context(), userID(r), queueID)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, list)
}

// @Summary		Turn Web Push on or off for a queue
// @Description	Sets whether the queue sends browser push notifications. A change raises the queue's version by one and writes a `channel_updated` event; sending the current value answers 200 and changes nothing. The setting is kept even while the instance has no VAPID keys (`available` is `false`), and takes effect once they are set up. Allowed in every queue state. Answers with the channel after the change. Needs `queue.manage_channels` (host and manager).
// @Description	A missing or null `enabled` answers 422 with the field error `{"pointer": "/enabled", "code": "required"}`; a value that is not a boolean answers 400 `malformed_request`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			channels
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int					true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string				true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		setWebPushRequest	true	"Whether Web Push is on"
// @Success		200				{object}	channelResponse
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
// @Router			/queues/{queueId}/channels/web-push [put]
func (h *Handler) setWebPush(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req setWebPushRequest
	if !httpx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}
	resp, err := h.svc.SetWebPush(r.Context(), userID(r), idem, queueID, *req.Enabled)
	queuecmd.Respond(w, r, h.logger, resp, err)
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
