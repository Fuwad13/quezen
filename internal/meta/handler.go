package meta

import (
	"context"
	"fmt"
	"net/http"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/invitation"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

const cacheControl = "public, max-age=300"

type LimitsReader interface {
	GetInstanceLimits(ctx context.Context) (repo.GetInstanceLimitsRow, error)
}

type Handler struct {
	body   metaResponse
	limits LimitsReader
	logger *zap.SugaredLogger
}

func NewHandler(apiVersion, webPushPublicKey string, limits LimitsReader, logger *zap.SugaredLogger) *Handler {
	body := metaResponse{
		APIVersion: apiVersion,
		Channels:   []string{},
		Limits: metaLimits{
			MembersPerQueue:            invitation.MaxMembers,
			PendingInvitationsPerQueue: invitation.MaxPendingInvitations,
		},
	}
	if webPushPublicKey != "" {
		body.WebPushPublicKey = &webPushPublicKey
		body.Channels = []string{"web_push"}
	}
	return &Handler{body: body, limits: limits, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Get("/meta", h.get)
}

// @Summary		Instance configuration
// @Description	What the web app needs before any other call: the API version, the Web Push public key, the notification channels the instance offers and its limits. Needs no sign-in.
// @Description	`web_push_public_key` is the instance's VAPID public key as unpadded base64url: decode it to bytes and pass it as `applicationServerKey` when subscribing to push. It is null, and `channels` has no `web_push`, while the instance has no VAPID keys. SMS is not offered yet. `limits.queues_per_host` and `limits.active_tickets_per_queue` can be changed by an admin, so a cached answer may be up to 5 minutes behind. `limits.retention_days` is null: tickets, with names and phone numbers, and their history are kept as long as their queue is. A number would mean they are removed after that many days. It says nothing about deleted queues, whose data the server removes some days after the delete.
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
	limits, err := h.limits.GetInstanceLimits(r.Context())
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, fmt.Errorf("get limits: %w", err))
		return
	}
	body := h.body
	body.Limits.QueuesPerHost = int(limits.QueuesPerHost)
	body.Limits.ActiveTicketsPerQueue = int(limits.ActiveTicketsPerQueue)
	w.Header().Set("Cache-Control", cacheControl)
	_ = httpx.Write(w, http.StatusOK, body)
}
