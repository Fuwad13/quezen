package ticket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ticketLink struct {
	StatusURL string `json:"status_url" format:"uri" example:"https://quezen.app/t/3fZq8KkR1mWc9Xo2LbYh7d"`
} //@name TicketLink

// @Summary		Get a ticket's link again
// @Description	Answers the ticket's own page, for someone who lost their link. It is the same `status_url` as in the join or walk-in answer, not a new one, so a page they still have open keeps working. Works for every ticket, whether a guest join, a signed-in join or a walk-in, and in every state. It only reads: it needs no `Idempotency-Key` and does not change the queue's version.
// @Description	The link is a credential: whoever has it can leave the line as that person and change their alerts. Show it only to the person the ticket belongs to. No ticket list, dashboard, stream or history contains it.
// @Description	Needs `ticket.operate` (host, manager or staff); a member without it gets 403 `forbidden` with `required_permission`. A ticket of another queue, an unknown ticket, or a queue the caller is not a member of answers 404 `not_found`. When the server cannot work the link out, which can happen for some older tickets, it answers 409 `link_unavailable`; retrying does not help.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId		path		int	true	"Queue id"	minimum(1)
// @Param			ticketId	path		int	true	"Ticket id"	minimum(1)
// @Success		200			{object}	ticketLink
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403			{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		409			{object}	httpx.Problem	"link_unavailable"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/tickets/{ticketId}/link [get]
func (h *MemberHandler) link(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	ticketID, ok := h.ticketID(w, r)
	if !ok {
		return
	}
	link, err := h.svc.TicketLink(r.Context(), memberID(r), queueID, ticketID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, link)
}

func (s *Service) TicketLink(ctx context.Context, userID uuid.UUID, queueID, ticketID int64) (ticketLink, error) {
	var t repo.Ticket
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
			UserID:     userID,
			Permission: access.TicketOperate,
			QueueID:    queueID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.TicketOperate)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		t, err = q.GetTicketInQueue(ctx, repo.GetTicketInQueueParams{ID: ticketID, QueueID: row.ID})
		if errors.Is(err, pgx.ErrNoRows) {
			return errTicketNotFound
		}
		if err != nil {
			return fmt.Errorf("get ticket: %w", err)
		}
		return nil
	})
	if err != nil {
		return ticketLink{}, err
	}
	if t.TokenKey == nil {
		return ticketLink{}, errLinkUnavailable
	}
	token := deriveToken(s.secret, t.QueueID, *t.TokenKey)
	if !bytes.Equal(hashToken(token), t.TokenHash) {
		return ticketLink{}, errLinkUnavailable
	}
	return ticketLink{StatusURL: s.statusURL(token)}, nil
}
