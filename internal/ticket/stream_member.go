package ticket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type dashboardEvent struct {
	Type    string     `json:"type" enums:"snapshot,view,end"`
	Version int64      `json:"version" minimum:"1"`
	View    *dashboard `json:"view,omitempty"`
	End     *live.End  `json:"end,omitempty"`
} //@name DashboardStreamEvent

func encodeDashboard(m live.Message) any {
	e := dashboardEvent{Type: m.Type, Version: m.Version, End: m.End}
	if v, ok := m.View.(dashboard); ok {
		e.View = &v
	}
	return e
}

func (s *Service) streamDashboardBase(ctx context.Context, queueID int64) (dashboardBase, error) {
	var base dashboardBase
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		row, err := q.GetQueue(ctx, queueID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errQueueDeleted
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		if row.DeletedAt != nil {
			base = dashboardBase{row: row, deleted: true}
			return nil
		}
		base, err = s.dashboardBase(ctx, q, row)
		return err
	})
	return base, err
}

func (s *Service) dashboardFor(ctx context.Context, base dashboardBase, userID uuid.UUID) (dashboard, bool, error) {
	q := s.store.Queries()
	role, err := q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: base.row.ID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return dashboard{}, false, nil
	}
	if err != nil {
		return dashboard{}, false, fmt.Errorf("get member role: %w", err)
	}
	queueView, err := queue.NewView(ctx, q, s.appURL, base.row, role)
	if err != nil {
		return dashboard{}, false, err
	}
	perms := queueView.MyAccess.Permissions
	if !slices.Contains(perms, access.QueueView) {
		return dashboard{}, false, nil
	}
	fullPhone := slices.Contains(perms, access.TicketViewPhone)
	return base.forCaller(queueView, fullPhone, userID), true, nil
}

func (s *Service) userTicketByRef(ctx context.Context, userID uuid.UUID, ref string) (repo.Ticket, error) {
	prefix, ok := parseRef(ref)
	if !ok {
		return repo.Ticket{}, errTicketNotFound
	}
	t, err := s.store.Queries().GetUserTicketByRef(ctx, repo.GetUserTicketByRefParams{UserID: &userID, Ref: prefix})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Ticket{}, errTicketNotFound
	}
	if err != nil {
		return repo.Ticket{}, fmt.Errorf("get ticket: %w", err)
	}
	return t, nil
}

// @Summary		Follow a queue's dashboard live
// @Description	A server-sent event stream of the member dashboard. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; needs `queue.view` (every member), so it never answers 403. Open it with `EventSource` (send the cookie; a Bearer token needs a client that sets headers). Each `data` line is one `DashboardStreamEvent` in JSON and `view` is the same `Dashboard` that `GET /queues/{queueId}/dashboard` answers for the caller, with the caller's `my_access` and the full phone numbers every member sees.
// @Description	The stream starts with `retry: 3000`, then a `snapshot` event with the current dashboard. After every change to the queue it sends a `view` event with the whole new dashboard. `snapshot` and `view` carry `id:` set to the queue version; keep the highest version shown and drop any event whose version is not higher. No event comes when only the expected wait moved with time; the GET route has the current one. A `: ping` comment comes every 15 seconds and about a second after each event. `Last-Event-ID` is accepted and ignored: every connection starts with a fresh snapshot.
// @Description	An `end` event comes before the server closes the stream for good: `token_expired` when the access token the stream opened with expires (refresh it, then open a new stream), `access_revoked` when the caller is no longer a member (removed or left), `queue_deleted`, both meaning call `EventSource.close()`, or `server_shutdown` (let the browser reconnect). If the stream closes without `end`, the browser reconnects by itself after 3 seconds. `session_ended` comes within about 15 seconds of the account being disabled by an admin: refreshing then answers 401 `account_disabled`, so do not reconnect. Signing out does not end an open stream; it ends at the token's expiry.
// @Description	Errors come before the stream starts, as problem+json. A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. `EventSource` does not retry after a non-200 answer and hides its status and headers, so when it closes before the first event, send `GET /queues/{queueId}/dashboard` to learn why. Besides the API-wide rate limit, the streams one account can have open at once may be capped. Both limits apply before the sign-in check: a request without a valid access token counts against its IP address, and can get 429 instead of 401. `EventSource` hides the 429 for too many open streams too: if the GET answers 200, treat the stream as capped, poll the GET, and try the stream again every 30 seconds. A client that reads the response itself can use the 429 and its `Retry-After`.
// @Tags			tickets
// @Produce		text/event-stream,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int				true	"Queue id"	minimum(1)
// @Success		200		{object}	dashboardEvent	"A text/event-stream; each data line is one of these"
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout (the stream could not open within 10 seconds)"
// @Router			/queues/{queueId}/stream [get]
func (h *StreamHandler) dashboardStream(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFromContext(r.Context())
	queueID, ok := pathID(r, "queueId")
	if !ok {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.openTimeout)
	defer cancel()
	sub := h.b.Subscribe(queueID)
	defer sub.Close()
	view, err := h.dashboardView(ctx, p.User.ID, queueID)
	if err != nil {
		queuecmd.WriteError(w, r.WithContext(ctx), h.logger, err)
		return
	}
	cancel()
	reload := func(notified int64) (live.Frame, error) {
		ctx, cancel := h.rebuildContext(r)
		defer cancel()
		base, err := h.bases.Do(queueID, notified, func() (dashboardBase, int64, error) {
			b, err := h.base(ctx, queueID)
			return b, b.row.Version, err
		})
		if errors.Is(err, errQueueDeleted) {
			return live.Frame{Version: notified, End: live.ReasonQueueDeleted}, nil
		}
		if err != nil {
			return live.Frame{}, err
		}
		if base.deleted {
			return live.Frame{Version: base.row.Version, End: live.ReasonQueueDeleted}, nil
		}
		v, ok, err := h.svc.dashboardFor(ctx, base, p.User.ID)
		if err != nil {
			return live.Frame{}, err
		}
		if !ok {
			return live.Frame{Version: base.row.Version, End: live.ReasonAccessRevoked}, nil
		}
		return live.Frame{Version: v.Version, View: v}, nil
	}
	defer metrics.StreamOpened("dashboard")()
	h.streamer.ServeUntil(w, r, sub, h.b.Done(), h.session(r), live.Frame{Version: view.Version, View: view}, reload, encodeDashboard)
}

// @Summary		Follow one of my tickets live
// @Description	A server-sent event stream of one of the signed-in user's tickets, for the status page on any device. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; no queue role is needed. Each `data` line is one `JoinerTicketStreamEvent` in JSON and `view` is the same `JoinerTicket` that `GET /me/tickets/{ticketRef}` answers.
// @Description	The stream starts with `retry: 3000`, then a `snapshot` event with the current view. After every change to the queue it sends a `view` event with the whole new view. `snapshot` and `view` carry `id:` set to the queue version; keep the highest version shown and drop any event whose version is not higher. No event comes when only the expected wait moved with time; the GET route has the current one. A `: ping` comment comes every 15 seconds and about a second after each event. `Last-Event-ID` is accepted and ignored: every connection starts with a fresh snapshot.
// @Description	An `end` event comes before the server closes the stream for good: `ticket_ended` after the final view, once the ticket is served, skipped, left, removed or cancelled (also right after the snapshot when it had already ended), `queue_deleted`, both meaning call `EventSource.close()`, `token_expired` when the access token the stream opened with expires (refresh it, then open a new stream), or `server_shutdown` (let the browser reconnect). If the stream closes without `end`, the browser reconnects by itself after 3 seconds. `session_ended` comes within about 15 seconds of the account being disabled by an admin: refreshing then answers 401 `account_disabled`, so do not reconnect. Signing out does not end an open stream; it ends at the token's expiry.
// @Description	Errors come before the stream starts, as problem+json. A ref that is not one of the caller's tickets answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`. `EventSource` does not retry after a non-200 answer and hides its status and headers, so when it closes before the first event, send `GET /me/tickets/{ticketRef}` to learn why. Besides the API-wide rate limit, the streams one account can have open at once may be capped. Both limits apply before the sign-in check: a request without a valid access token counts against its IP address, and can get 429 instead of 401. `EventSource` hides the 429 for too many open streams too: if the GET answers 200, treat the stream as capped, poll the GET, and try the stream again every 30 seconds. A client that reads the response itself can use the 429 and its `Retry-After`.
// @Tags			my-tickets
// @Produce		text/event-stream,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef	path		string				true	"The ticket's public ref"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicketEvent	"A text/event-stream; each data line is one of these"
// @Failure		401			{object}	httpx.Problem		"unauthenticated, token_expired, account_disabled"
// @Failure		404			{object}	httpx.Problem		"not_found"
// @Failure		410			{object}	httpx.Problem		"queue_deleted"
// @Failure		429			{object}	httpx.Problem		"rate_limited"
// @Header			429			{integer}	Retry-After			"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem		"internal_error"
// @Failure		503			{object}	httpx.Problem		"timeout (the stream could not open within 10 seconds)"
// @Router			/me/tickets/{ticketRef}/stream [get]
func (h *StreamHandler) myTicketStream(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFromContext(r.Context())
	ref := chi.URLParam(r, "ticketRef")
	ctx, cancel := context.WithTimeout(r.Context(), h.openTimeout)
	defer cancel()
	or := r.WithContext(ctx)
	t, err := h.svc.userTicketByRef(ctx, p.User.ID, ref)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	sub := h.b.Subscribe(t.QueueID)
	defer sub.Close()
	view, err := h.svc.MyTicket(ctx, p.User.ID, ref)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	cancel()
	defer metrics.StreamOpened("my_ticket")()
	h.serveJoiner(w, r, sub, t, view, h.session(r), func(ctx context.Context) (joinerTicket, error) {
		return h.svc.MyTicket(ctx, p.User.ID, ref)
	})
}
