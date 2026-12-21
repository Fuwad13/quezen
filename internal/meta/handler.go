package meta

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/invitation"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
)

const cacheControl = "public, max-age=300"

type Handler struct {
	body metaResponse
}

func NewHandler(apiVersion, webPushPublicKey string) *Handler {
	body := metaResponse{
		APIVersion: apiVersion,
		Channels:   []string{},
		Limits: metaLimits{
			QueuesPerHost:              queue.MaxHostedQueues,
			MembersPerQueue:            invitation.MaxMembers,
			PendingInvitationsPerQueue: invitation.MaxPendingInvitations,
			ActiveTicketsPerQueue:      queuecmd.MaxActiveTickets,
		},
	}
	if webPushPublicKey != "" {
		body.WebPushPublicKey = &webPushPublicKey
		body.Channels = []string{"web_push"}
	}
	return &Handler{body: body}
}

func (h *Handler) Routes(r chi.Router) {
	r.Get("/meta", h.get)
}

// @Summary		Instance configuration
// @Description	What the web app needs before any other call: the API version, the Web Push public key, the notification channels the instance offers and its limits. Needs no sign-in.
// @Description	`web_push_public_key` is the instance's VAPID public key as unpadded base64url: decode it to bytes and pass it as `applicationServerKey` when subscribing to push. It is null, and `channels` has no `web_push`, while the instance has no VAPID keys. SMS is not offered yet. `limits.retention_days` is null: tickets and their history are kept as long as the queue is, and deleting the queue's data is not automatic; a number would mean records older than that many days are removed.
// @Description	May be cached: the answer is the same for every caller and sets no cookies, so it is sent with `Cache-Control: public, max-age=300`. Error answers stay `no-store`.
// @Tags			meta
// @Produce		json,application/problem+json
// @Success		200	{object}	metaResponse
// @Header			200	{string}	Cache-Control	"public, max-age=300"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/meta [get]
func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", cacheControl)
	_ = httpx.Write(w, http.StatusOK, h.body)
}
