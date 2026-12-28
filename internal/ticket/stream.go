package ticket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/internal/auth"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

const (
	streamOpenTimeout    = 10 * time.Second
	streamRebuildTimeout = 10 * time.Second
	accountStatusActive  = "active"
)

type publicQueueEvent struct {
	Type    string       `json:"type" enums:"snapshot,view,end"`
	Version int64        `json:"version" minimum:"1"`
	View    *publicQueue `json:"view,omitempty"`
	End     *live.End    `json:"end,omitempty"`
} //@name PublicQueueStreamEvent

type joinerTicketEvent struct {
	Type    string        `json:"type" enums:"snapshot,view,end"`
	Version int64         `json:"version" minimum:"1"`
	View    *joinerTicket `json:"view,omitempty"`
	End     *live.End     `json:"end,omitempty"`
} //@name JoinerTicketStreamEvent

type joinerSnapshot struct {
	row      repo.Queue
	deleted  bool
	at       time.Time
	pace     pace
	channels channels
	rail     railNumbers
	tickets  map[int64]repo.Ticket
	ahead    map[int64]int32
}

type StreamHandler struct {
	svc            *Service
	b              live.Broadcaster
	logger         *zap.SugaredLogger
	streamer       live.Streamer
	openTimeout    time.Duration
	rebuildTimeout time.Duration
	publicView     func(ctx context.Context, slug string) (publicQueue, error)
	ticketView     func(ctx context.Context, token string) (joinerTicket, error)
	snapshot       func(ctx context.Context, queueID int64) (joinerSnapshot, error)
	publics        live.Group[publicQueue]
	joiners        live.Group[joinerSnapshot]
	requireUser    func(http.Handler) http.Handler
	dashboardView  func(ctx context.Context, userID uuid.UUID, queueID int64) (dashboard, error)
	base           func(ctx context.Context, queueID int64) (dashboardBase, error)
	bases          live.Group[dashboardBase]
}

func NewStreamHandler(svc *Service, b live.Broadcaster, requireUser func(http.Handler) http.Handler, logger *zap.SugaredLogger) *StreamHandler {
	return &StreamHandler{
		svc:            svc,
		b:              b,
		logger:         logger,
		streamer:       live.NewStreamer(logger),
		openTimeout:    streamOpenTimeout,
		rebuildTimeout: streamRebuildTimeout,
		publicView:     svc.PublicQueue,
		ticketView:     svc.Ticket,
		snapshot:       svc.joinerSnapshot,
		requireUser:    requireUser,
		dashboardView:  svc.Dashboard,
		base:           svc.streamDashboardBase,
	}
}

func (h *StreamHandler) Routes(r chi.Router) {
	r.Get("/public/queues/{slug}/stream", h.publicStream)
	r.Get("/tickets/{ticketToken}/stream", h.ticketStream)
	r.With(h.requireUser).Get("/queues/{queueId}/stream", h.dashboardStream)
	r.With(h.requireUser).Get("/me/tickets/{ticketRef}/stream", h.myTicketStream)
}

func (s *Service) queueIDBySlug(ctx context.Context, slug string) (int64, error) {
	row, err := s.queueBySlug(ctx, s.store.Queries(), slug)
	return row.ID, err
}

func (s *Service) ticketByToken(ctx context.Context, token string) (repo.Ticket, error) {
	if !validToken(token) {
		return repo.Ticket{}, errTicketNotFound
	}
	t, err := s.store.Queries().GetTicketByTokenHash(ctx, hashToken(token))
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Ticket{}, errTicketNotFound
	}
	if err != nil {
		return repo.Ticket{}, fmt.Errorf("get ticket: %w", err)
	}
	return t, nil
}

func (s *Service) joinerSnapshot(ctx context.Context, queueID int64) (joinerSnapshot, error) {
	snap := joinerSnapshot{tickets: map[int64]repo.Ticket{}, ahead: map[int64]int32{}}
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		row, err := q.GetQueue(ctx, queueID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errQueueDeleted
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		snap.row, snap.at = row, s.now()
		if row.DeletedAt != nil {
			snap.deleted = true
			return nil
		}
		if snap.channels, err = s.queueChannels(ctx, q, row); err != nil {
			return err
		}
		tickets, err := q.ListStreamTickets(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list active tickets: %w", err)
		}
		snap.rail = railNumbersOf(tickets)
		if err := snap.rail.addCounters(ctx, q, row); err != nil {
			return err
		}
		var waiting int32
		for _, t := range tickets {
			snap.tickets[t.ID] = t
			if t.State == stateWaiting {
				snap.ahead[t.ID] = waiting
				waiting++
			}
		}
		if waiting > 0 {
			if snap.pace, err = s.pace(ctx, q, row); err != nil {
				return err
			}
		}
		return nil
	})
	return snap, err
}

func (snap joinerSnapshot) view(ticketID int64) (joinerTicket, bool) {
	t, ok := snap.tickets[ticketID]
	if !ok {
		return joinerTicket{}, false
	}
	return joinerViewOf(snap.row, infoOf(snap.row, t, snap.ahead[ticketID], snap.pace), snap.channels, snap.rail, snap.at), true
}

func (h *StreamHandler) session(r *http.Request) live.Session {
	p, _ := auth.PrincipalFromContext(r.Context())
	return live.Session{Until: p.AccessExpiresAt, Ended: func() bool {
		ctx, cancel := h.rebuildContext(r)
		defer cancel()
		active, err := h.svc.accountActive(ctx, p.User.ID)
		if err != nil {
			h.logger.Errorw("stream account check failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
			return false
		}
		return !active
	}}
}

func (s *Service) accountActive(ctx context.Context, userID uuid.UUID) (bool, error) {
	user, err := s.store.Queries().GetUserByID(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get user: %w", err)
	}
	return user.Status == accountStatusActive, nil
}

func ticketEnded(state string) bool {
	return state != stateWaiting && state != stateCalled && state != stateServing
}

func (h *StreamHandler) rebuildContext(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(r.Context()), h.rebuildTimeout)
}

func encodePublic(m live.Message) any {
	e := publicQueueEvent{Type: m.Type, Version: m.Version, End: m.End}
	if v, ok := m.View.(publicQueue); ok {
		e.View = &v
	}
	return e
}

func encodeJoiner(m live.Message) any {
	e := joinerTicketEvent{Type: m.Type, Version: m.Version, End: m.End}
	if v, ok := m.View.(joinerTicket); ok {
		e.View = &v
	}
	return e
}

// @Summary		Follow a queue's public page live
// @Description	A server-sent event stream of the queue's public page, for the join page. No sign-in. Open it with `EventSource`; each `data` line is one `PublicQueueStreamEvent` in JSON and `view` is the same `PublicQueue` that `GET /public/queues/{slug}` answers.
// @Description	The stream starts with `retry: 3000`, then a `snapshot` event with the current view. After every change to the queue it sends a `view` event with the whole new view. `snapshot` and `view` carry `id:` set to the queue version; keep the highest version shown and drop any event whose version is not higher. No event comes when only the expected wait moved with time; the GET route has the current one. A `: ping` comment comes every 15 seconds and about a second after each event. `Last-Event-ID` is accepted and ignored: every connection starts with a fresh snapshot.
// @Description	An `end` event comes before the server closes the stream for good: `queue_deleted` (call `EventSource.close()`) or `server_shutdown` (let the browser reconnect). If the stream closes without `end`, the browser reconnects by itself after 3 seconds.
// @Description	Errors come before the stream starts, as problem+json. `EventSource` does not retry after a non-200 answer and hides its status and headers, so when it closes before the first event, send `GET /public/queues/{slug}` to learn why. Besides the API-wide rate limit, the streams one account (a request with a valid access token) or one IP address (any other) can have open at once may be capped. `EventSource` hides the 429 for too many open streams too: if the GET answers 200, treat the stream as capped, poll the GET, and try the stream again every 30 seconds. A client that reads the response itself can use the 429 and its `Retry-After`.
// @Tags			public
// @Produce		text/event-stream,application/problem+json
// @Param			slug	path		string				true	"The queue's public slug"
// @Success		200		{object}	publicQueueEvent	"A text/event-stream; each data line is one of these"
// @Failure		404		{object}	httpx.Problem		"not_found"
// @Failure		410		{object}	httpx.Problem		"queue_deleted"
// @Failure		429		{object}	httpx.Problem		"rate_limited"
// @Header			429		{integer}	Retry-After			"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem		"internal_error"
// @Failure		503		{object}	httpx.Problem		"timeout (the stream could not open within 10 seconds)"
// @Router			/public/queues/{slug}/stream [get]
func (h *StreamHandler) publicStream(w http.ResponseWriter, r *http.Request) {
	slug := chi.URLParam(r, "slug")
	ctx, cancel := context.WithTimeout(r.Context(), h.openTimeout)
	defer cancel()
	or := r.WithContext(ctx)
	queueID, err := h.svc.queueIDBySlug(ctx, slug)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	sub := h.b.Subscribe(queueID)
	defer sub.Close()
	view, err := h.publicView(ctx, slug)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	cancel()
	reload := func(notified int64) (live.Frame, error) {
		ctx, cancel := h.rebuildContext(r)
		defer cancel()
		v, err := h.publics.Do(queueID, notified, func() (publicQueue, int64, error) {
			v, err := h.publicView(ctx, slug)
			return v, v.Version, err
		})
		if errors.Is(err, errQueueDeleted) || errors.Is(err, queuecmd.ErrNotFound) {
			return live.Frame{Version: notified, End: live.ReasonQueueDeleted}, nil
		}
		if err != nil {
			return live.Frame{}, err
		}
		return live.Frame{Version: v.Version, View: v}, nil
	}
	defer metrics.StreamOpened("public")()
	h.streamer.Serve(w, r, sub, h.b.Done(), live.Frame{Version: view.Version, View: view}, reload, encodePublic)
}

// @Summary		Follow a ticket live
// @Description	A server-sent event stream of the joiner's ticket, for the status page, opened with the private `token` from the join answer. No sign-in: the token is the credential. Open it with `EventSource`; each `data` line is one `JoinerTicketStreamEvent` in JSON and `view` is the same `JoinerTicket` that `GET /tickets/{ticketToken}` answers.
// @Description	The stream starts with `retry: 3000`, then a `snapshot` event with the current view. After every change to the queue it sends a `view` event with the whole new view (position, people ahead, expected wait, `queue.serving_number` and `queue.front_numbers` move as others are served or leave). `snapshot` and `view` carry `id:` set to the queue version; keep the highest version shown and drop any event whose version is not higher. No event comes when only the expected wait moved with time; the GET route has the current one. A `: ping` comment comes every 15 seconds and about a second after each event. `Last-Event-ID` is accepted and ignored: every connection starts with a fresh snapshot.
// @Description	An `end` event comes before the server closes the stream for good: `ticket_ended` after the final view, once the ticket is served, skipped, left, removed or cancelled (also right after the snapshot when it had already ended), `queue_deleted`, both meaning call `EventSource.close()`, or `server_shutdown` (let the browser reconnect). If the stream closes without `end`, the browser reconnects by itself after 3 seconds.
// @Description	Errors come before the stream starts, as problem+json. A token that is not 22 letters and digits, or that is unknown, answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`. `EventSource` does not retry after a non-200 answer and hides its status and headers, so when it closes before the first event, send `GET /tickets/{ticketToken}` to learn why. Besides the API-wide rate limit, the streams one account (a request with a valid access token) or one IP address (any other) can have open at once may be capped. `EventSource` hides the 429 for too many open streams too: if the GET answers 200, treat the stream as capped, poll the GET, and try the stream again every 30 seconds. A client that reads the response itself can use the 429 and its `Retry-After`.
// @Tags			public
// @Produce		text/event-stream,application/problem+json
// @Param			ticketToken	path		string				true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicketEvent	"A text/event-stream; each data line is one of these"
// @Failure		404			{object}	httpx.Problem		"not_found"
// @Failure		410			{object}	httpx.Problem		"queue_deleted"
// @Failure		429			{object}	httpx.Problem		"rate_limited"
// @Header			429			{integer}	Retry-After			"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem		"internal_error"
// @Failure		503			{object}	httpx.Problem		"timeout (the stream could not open within 10 seconds)"
// @Router			/tickets/{ticketToken}/stream [get]
func (h *StreamHandler) ticketStream(w http.ResponseWriter, r *http.Request) {
	token := chi.URLParam(r, "ticketToken")
	ctx, cancel := context.WithTimeout(r.Context(), h.openTimeout)
	defer cancel()
	or := r.WithContext(ctx)
	t, err := h.svc.ticketByToken(ctx, token)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	sub := h.b.Subscribe(t.QueueID)
	defer sub.Close()
	view, err := h.ticketView(ctx, token)
	if err != nil {
		queuecmd.WriteError(w, or, h.logger, err)
		return
	}
	cancel()
	defer metrics.StreamOpened("ticket")()
	h.serveJoiner(w, r, sub, t, view, live.Session{}, func(ctx context.Context) (joinerTicket, error) {
		return h.ticketView(ctx, token)
	})
}

func (h *StreamHandler) serveJoiner(w http.ResponseWriter, r *http.Request, sub live.Subscription, t repo.Ticket, view joinerTicket, session live.Session, final func(ctx context.Context) (joinerTicket, error)) {
	first := live.Frame{Version: view.Version, View: view}
	if ticketEnded(view.Ticket.State) {
		first.End = live.ReasonTicketEnded
	}
	reload := func(notified int64) (live.Frame, error) {
		ctx, cancel := h.rebuildContext(r)
		defer cancel()
		snap, err := h.joiners.Do(t.QueueID, notified, func() (joinerSnapshot, int64, error) {
			snap, err := h.snapshot(ctx, t.QueueID)
			return snap, snap.row.Version, err
		})
		if errors.Is(err, errQueueDeleted) {
			return live.Frame{Version: notified, End: live.ReasonQueueDeleted}, nil
		}
		if err != nil {
			return live.Frame{}, err
		}
		if snap.deleted {
			return live.Frame{Version: snap.row.Version, End: live.ReasonQueueDeleted}, nil
		}
		if v, ok := snap.view(t.ID); ok {
			return live.Frame{Version: v.Version, View: v}, nil
		}
		final, err := final(ctx)
		if errors.Is(err, errQueueDeleted) {
			return live.Frame{Version: notified, End: live.ReasonQueueDeleted}, nil
		}
		if err != nil {
			return live.Frame{}, err
		}
		return live.Frame{Version: final.Version, View: final, End: live.ReasonTicketEnded}, nil
	}
	h.streamer.ServeUntil(w, r, sub, h.b.Done(), session, first, reload, encodeJoiner)
}
