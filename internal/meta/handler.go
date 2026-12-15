package meta

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
)

const (
	membersPerQueue            = 20
	pendingInvitationsPerQueue = 20
	retentionDays              = 7

	cacheControl = "public, max-age=300"
)

type Handler struct {
	body metaResponse
}

func NewHandler(apiVersion string) *Handler {
	return &Handler{body: metaResponse{
		APIVersion: apiVersion,
		Channels:   []string{},
		Limits: metaLimits{
			QueuesPerHost:              queue.MaxHostedQueues,
			MembersPerQueue:            membersPerQueue,
			PendingInvitationsPerQueue: pendingInvitationsPerQueue,
			ActiveTicketsPerQueue:      queuecmd.MaxActiveTickets,
			RetentionDays:              retentionDays,
		},
	}}
}

func (h *Handler) Routes(r chi.Router) {
	r.Get("/meta", h.get)
}

// @Summary		Instance configuration
// @Description	What the web app needs before any other call: the API version, the Web Push public key (null while the instance has none), the notification channels it offers (empty for now) and its limits. Needs no sign-in.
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
