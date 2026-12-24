package account

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

type Handler struct {
	svc          *Service
	requireUser  func(http.Handler) http.Handler
	clearCookies func(http.ResponseWriter)
	logger       *zap.SugaredLogger
}

func NewHandler(svc *Service, requireUser func(http.Handler) http.Handler, clearCookies func(http.ResponseWriter), logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, requireUser: requireUser, clearCookies: clearCookies, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.With(h.requireUser).Delete("/me", h.delete)
}

// @Summary		Delete the account
// @Description	Deletes the signed-in user's account for good, in one step that either happens completely or not at all. There is no undo and no confirmation here, so ask the user to confirm first.
// @Description	**Queues they host** are deleted with everything in them: tickets, names, phone numbers, history, members and invitations. Open pages of those queues get a stream `end` with reason `queue_deleted`; afterwards their links answer 404 `not_found`, not 410. People in line get no push notification, because their tickets and subscriptions are gone. **Queues they help run** stay, and the user leaves them (a `member_removed` event). **Tickets they hold** in other queues keep their place and carry on as guest tickets with the name they joined with; only the ticket's private link opens them. Past actions in other queues' history stay without the user's name.
// @Description	Answers 409 `counter_busy` and deletes nothing while the user is the last member at a counter, in a queue someone else hosts, with a `called` or `serving` ticket; `detail` names the queue. Serve, skip or move back those people first.
// @Description	Every session of the user ends and both token cookies are cleared. No `Idempotency-Key` is needed: a retry after the account is gone answers 401 `unauthenticated`, so treat that as deleted. Signing in again with the same Google account makes a new, empty account.
// @Description	Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Tags			account
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Success		204	"Deleted"
// @Header			204	{string}	Set-Cookie		"Clears __Host-qa_at and __Secure-qa_rt"
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403	{object}	httpx.Problem	"origin_mismatch"
// @Failure		409	{object}	httpx.Problem	"counter_busy"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"queue_busy (nothing was deleted, send it again), timeout"
// @Header			503	{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me [delete]
func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFromContext(r.Context())
	resp, err := h.svc.Delete(r.Context(), p.User.ID)
	if err == nil {
		h.clearCookies(w)
	}
	queuecmd.Respond(w, r, h.logger, resp, err)
}
