package invitation

import (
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

const queuesPath = "/api/v1/queues/"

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
	r.Route("/queues/{queueId}/invitations", func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/", h.list)
		r.Post("/", h.create)
		r.Delete("/{invitationId}", h.revoke)
	})
	r.Route("/me/invitations", func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/", h.listMine)
		r.Post("/{invitationId}/accept", h.accept)
		r.Post("/{invitationId}/decline", h.decline)
	})
}

// @Summary		Invite someone to a queue
// @Description	Invites an email address as `manager` or `staff`. The invitation expires 7 days after it is made. No email is sent: the host tells the person, who signs in with Google using that address and accepts it from `GET /me/invitations`. The answer is the same whether or not an account exists for the address. Creating an invitation writes no queue event and leaves the queue's `version` unchanged. Needs `queue.manage_members` (host only).
// @Description	The email is matched case-insensitively. 409 `already_member` when a member of the queue has that email, `invitation_pending` when it already has a pending invitation (revoke it first to change the role), `member_limit` when the queue has 20 members (host included), and `invitation_limit` when it has 20 pending invitations. Invitations past their expiry do not count and are stored as `expired` by this call.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			invitations
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int						true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string					true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		createInvitationRequest	true	"Who to invite and as what"
// @Success		201				{object}	invitationResponse
// @Header			201				{string}	Location		"/api/v1/queues/{queueId}/invitations/{invitationId}"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"already_member, invitation_pending, member_limit, invitation_limit"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/invitations [post]
func (h *Handler) create(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.pathID(w, r, "queueId")
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req createInvitationRequest
	if !httpx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}
	resp, err := h.svc.Create(r.Context(), userID(r), idem, queueID, req)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	var body struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(resp.Body, &body) == nil && body.ID > 0 {
		w.Header().Set("Location", queuesPath+strconv.FormatInt(queueID, 10)+"/invitations/"+strconv.FormatInt(body.ID, 10))
	}
	queuecmd.WriteResponse(w, resp)
}

// @Summary		List a queue's invitations
// @Description	The queue's pending invitations, newest first, at most 20 live ones. An invitation past its expiry stays in the list with `status` `expired` until the host revokes it or creates another invitation. Accepted, declined and revoked invitations are not listed. Needs `queue.manage_members` (host only); other members get 403 `forbidden`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			invitations
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	invitationList
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/invitations [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.pathID(w, r, "queueId")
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

// @Summary		Revoke an invitation
// @Description	Withdraws a pending invitation, including one past its expiry, which removes it from the list. An invitation that was already accepted, declined or revoked answers 409 `invitation_not_pending`; an id that is not an invitation of this queue answers 404 `not_found`. Writes no queue event and leaves the queue's `version` unchanged. Needs `queue.manage_members` (host only).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on create.
// @Tags			invitations
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path	int		true	"Queue id"									minimum(1)
// @Param			invitationId	path	int		true	"Invitation id"								minimum(1)
// @Param			Idempotency-Key	header	string	true	"UUID made by the client for this action"	format(uuid)
// @Success		204				"Revoked"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invitation_not_pending"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/invitations/{invitationId} [delete]
func (h *Handler) revoke(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.pathID(w, r, "queueId")
	if !ok {
		return
	}
	invitationID, ok := h.pathID(w, r, "invitationId")
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	h.respond(w, r)(h.svc.Revoke(r.Context(), userID(r), idem, queueID, invitationID))
}

// @Summary		List my invitations
// @Description	Pending invitations addressed to the caller's account email, the address Google verified when the account was made, matched case-insensitively. Newest first. Expired invitations and those to deleted queues are left out.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			invitations
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Success		200	{object}	myInvitationList
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/me/invitations [get]
func (h *Handler) listMine(w http.ResponseWriter, r *http.Request) {
	list, err := h.svc.ListMine(r.Context(), userID(r))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, list)
}

// @Summary		Accept an invitation
// @Description	Makes the caller a member of the queue in the offered role. Only for an invitation addressed to the caller's account email; any other id answers 404 `not_found`, as does an invitation to a deleted queue. Adds the member, raises the queue's `version` by 1 and writes a `member_added` event, in one transaction under the queue lock.
// @Description	409 `invitation_not_pending` when the invitation expired or was revoked, accepted or declined; `already_member` when the caller is already a member; `member_limit` when the queue has 20 members.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			invitations
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			invitationId	path		int		true	"Invitation id"								minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	acceptedInvitation
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invitation_not_pending, already_member, member_limit"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/invitations/{invitationId}/accept [post]
func (h *Handler) accept(w http.ResponseWriter, r *http.Request) {
	invitationID, ok := h.pathID(w, r, "invitationId")
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	h.respond(w, r)(h.svc.Accept(r.Context(), userID(r), idem, invitationID))
}

// @Summary		Decline an invitation
// @Description	Turns down an invitation addressed to the caller's account email; any other id answers 404 `not_found`. 409 `invitation_not_pending` when it expired or was revoked, accepted or declined. Writes no queue event.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on accept.
// @Tags			invitations
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			invitationId	path	int		true	"Invitation id"								minimum(1)
// @Param			Idempotency-Key	header	string	true	"UUID made by the client for this action"	format(uuid)
// @Success		204				"Declined"
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"invitation_not_pending"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/invitations/{invitationId}/decline [post]
func (h *Handler) decline(w http.ResponseWriter, r *http.Request) {
	invitationID, ok := h.pathID(w, r, "invitationId")
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	h.respond(w, r)(h.svc.Decline(r.Context(), userID(r), idem, invitationID))
}

func (h *Handler) pathID(w http.ResponseWriter, r *http.Request, name string) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, name), 10, 64)
	if err != nil || id < 1 {
		if name == "queueId" {
			h.writeError(w, r, queuecmd.ErrNotFound)
		} else {
			h.writeError(w, r, errNotFound)
		}
		return 0, false
	}
	return id, true
}

func (h *Handler) respond(w http.ResponseWriter, r *http.Request) func(queuecmd.Response, error) {
	return func(resp queuecmd.Response, err error) {
		queuecmd.Respond(w, r, h.logger, resp, err)
	}
}

func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	queuecmd.WriteError(w, r, h.logger, err)
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
