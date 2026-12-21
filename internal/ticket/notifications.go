package ticket

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
)

type updateNotificationsRequest struct {
	NotificationsOn queue.Field[bool] `json:"notifications_on,omitempty" swaggertype:"boolean"`
} //@name TicketNotificationsUpdate

func checkNotifications(req updateNotificationsRequest) (bool, *queuecmd.Error) {
	switch {
	case !req.NotificationsOn.Set:
		return false, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "", Code: "no_fields", Message: "send at least one field to change"})
	case req.NotificationsOn.Null:
		return false, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/notifications_on", Code: "not_allowed", Message: "cannot be null"})
	}
	return req.NotificationsOn.Value, nil
}

func (s *Service) SetNotifications(ctx context.Context, token string, on bool) (queuecmd.Response, error) {
	if !validToken(token) {
		return queuecmd.Response{}, errTicketNotFound
	}
	hash := hashToken(token)
	return queuecmd.RunLocked(ctx, s.pool, func(q *repo.Queries) (int, any, error) {
		row, err := q.LockQueueByTokenHash(ctx, hash)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock queue: %w", err)
		}
		if row.DeletedAt != nil {
			return 0, nil, errQueueDeleted
		}
		t, err := q.LockTicketByTokenHash(ctx, hash)
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		return s.setNotificationsLocked(ctx, q, row, t, on)
	})
}

func (s *Service) setNotificationsLocked(ctx context.Context, q *repo.Queries, row repo.Queue, t repo.Ticket, on bool) (int, any, error) {
	if t.State != stateWaiting && t.State != stateCalled {
		return 0, nil, queuecmd.TicketInvalidTransition(t.State)
	}
	if t.NotificationsOn == on {
		view, err := s.joinerView(ctx, q, row, t)
		return http.StatusOK, view, err
	}
	changed, err := q.SetTicketNotifications(ctx, repo.SetTicketNotificationsParams{ID: t.ID, NotificationsOn: on})
	if err != nil {
		return 0, nil, fmt.Errorf("set ticket notifications: %w", err)
	}
	updated, err := q.BumpQueueVersion(ctx, row.ID)
	if err != nil {
		return 0, nil, fmt.Errorf("bump queue version: %w", err)
	}
	if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{
		Type:     "ticket_notifications_changed",
		Actor:    queuecmd.JoinerActor(),
		TicketID: &t.ID,
		Payload: map[string]any{
			"number":           t.Number,
			"notifications_on": on,
			"before":           map[string]any{"notifications_on": t.NotificationsOn},
		},
	}); err != nil {
		return 0, nil, err
	}
	view, err := s.joinerView(ctx, q, updated, changed)
	return http.StatusOK, view, err
}

// @Summary		Turn ticket notifications on or off
// @Description	Sets whether this ticket gets notifications, opened with the private `token` from the join answer. No sign-in: the token is the credential. Send `{"notifications_on": true}` or `false`. It is a merge patch: an empty body answers 422 `validation_failed` with the field error `{"pointer": "", "code": "no_fields"}`, `null` gives `not_allowed` at `/notifications_on`, and a field other than `notifications_on` gives `unknown_field`.
// @Description	Send no `Idempotency-Key`: setting a value twice is safe, and a ticket that already has the value answers 200 with the ticket as it is, changing nothing. A change raises the queue `version` by 1.
// @Description	Works while the queue is open, paused or closed. Only a waiting or called ticket can change: a ticket being served (`serving`), or that was served, skipped (`no_show`), left, removed or cancelled answers 409 `invalid_transition` with `current_state`, even if it already has the value. A token that is not 22 letters and digits, or that is unknown, answers 404 `not_found`. A deleted queue answers 410 `queue_deleted`.
// @Tags			public
// @Accept			json
// @Produce		json,application/problem+json
// @Param			ticketToken	path		string						true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Param			body		body		updateNotificationsRequest	true	"The new setting"
// @Success		200			{object}	joinerTicket				"The ticket with the new setting"
// @Failure		400			{object}	httpx.Problem				"malformed_request"
// @Failure		404			{object}	httpx.Problem				"not_found"
// @Failure		409			{object}	httpx.Problem				"invalid_transition (with current_state)"
// @Failure		410			{object}	httpx.Problem				"queue_deleted"
// @Failure		422			{object}	httpx.Problem				"validation_failed"
// @Failure		429			{object}	httpx.Problem				"rate_limited"
// @Header			429			{integer}	Retry-After					"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem				"internal_error"
// @Failure		503			{object}	httpx.Problem				"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After					"Seconds to wait before retrying, sent with queue_busy"
// @Router			/tickets/{ticketToken} [patch]
func (h *Handler) setNotifications(w http.ResponseWriter, r *http.Request) {
	var req updateNotificationsRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	on, bad := checkNotifications(req)
	if bad != nil {
		queuecmd.WriteError(w, r, h.logger, bad)
		return
	}
	resp, err := h.svc.SetNotifications(r.Context(), chi.URLParam(r, "ticketToken"), on)
	queuecmd.Respond(w, r, h.logger, resp, err)
}
